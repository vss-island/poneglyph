//! The log of a copy as Raft sees it: a list of entries, counted from 1. Each entry is a frame.
//!
//! The copies store the same bytes. So the position of a frame, its checksum and everything else about
//! the log is the same on all of them, up to where they differ.

use std::cell::RefCell;
use std::io;

use raft::prelude::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState};

use super::end::{End, EndFile};
use super::repair::forget_saved;
use super::vote::{Members, Vote, VoteFile};
use crate::log::{FILE_HEADER_LEN, Log, LogIdentity, LogPosition, Replay};
use crate::numbers::{Epoch, Lsn};
use crate::record::{Copies, Record};
use crate::storage::{Storage, StorageError};

/// Remembers the place of every so many-th frame. The others are found by going on from there.
const MARK_EVERY: u64 = if cfg!(test) { 4 } else { 64 };

pub(super) struct Frames<S> {
    log: Log<S>,
    vote: VoteFile,
    /// The frames that say who has the copies, and that are not confirmed yet as far as this copy knows.
    /// `vote` has what was confirmed before them.
    changes: Vec<Members>,
    /// Who had the copies after each of these changes, or after one was cut off, since the last
    /// [`Self::take_steps`].
    steps: Vec<Copies>,
    /// Where frame 1 starts, and every [`MARK_EVERY`]-th after it.
    marks: Vec<u64>,
    /// Each term that has a frame, with its first one.
    terms: Vec<(Epoch, u64)>,
    count: u64,
    /// How many frames were certainly confirmed when the log was opened.
    confirmed: u64,
    /// How far the log goes, or how far it went before a part of it was lost.
    end: EndFile,
    /// Whether there can be files of [`super::repair`].
    may_have_saved: bool,
    /// Why a frame could not be read. Raft doesn't pass that on.
    failure: RefCell<Option<StorageError>>,
}

/// Finds the frames of a log that say who has the copies.
#[derive(Default)]
struct Changes {
    /// How many frames there were before this one.
    frames: u64,
    /// With the number of the frame, counted from where it began to look.
    changes: Vec<(u64, Copies)>,
}

impl Replay for Changes {
    fn record(&mut self, _: Lsn, entry: &crate::record::Entry) -> Result<(), StorageError> {
        if let Record::Copies(copies) = &entry.record {
            self.changes.push((self.frames + 1, copies.clone()));
        }
        Ok(())
    }

    fn end_frame(&mut self, _: LogPosition) -> Result<(), StorageError> {
        self.frames += 1;
        Ok(())
    }
}

impl<S: Storage> Frames<S> {
    /// `confirmed` is the end of what the store has, if it has anything.
    pub fn open(
        storage: S,
        identity: &LogIdentity,
        confirmed: Option<LogPosition>,
        vote: VoteFile,
    ) -> Result<Self, StorageError> {
        let mut found = Changes::default();
        let log = Log::open(storage, identity, confirmed, &mut found)?;
        let end = EndFile::open(vote.directory(), *identity)?;
        let mut frames = Self {
            log,
            vote,
            changes: Vec::new(),
            steps: Vec::new(),
            marks: Vec::new(),
            terms: Vec::new(),
            count: 0,
            confirmed: 0,
            end,
            may_have_saved: true,
            failure: RefCell::new(None),
        };
        let mut offset = FILE_HEADER_LEN as u64;
        while offset < frames.log.position().offset {
            let (len, term) = frames.log.frame_at(offset)?;
            if term < frames.last_term() {
                let detail = format!("the term of the frame at byte {offset} goes back");
                return Err(StorageError::Corrupt(detail));
            }
            frames.note(offset, term);
            offset += len;
            if confirmed.is_some_and(|c| c.offset == offset) {
                frames.confirmed = frames.count;
            }
        }
        if confirmed.is_some() && frames.confirmed == 0 {
            let detail = "the store ends in the middle of a frame";
            return Err(StorageError::Corrupt(detail.into()));
        }
        // The store has nothing about them, but whoever wrote it had first put them into the vote file.
        let since = frames.vote.members().since;
        let found = found.changes.into_iter().map(|(frame, copies)| Members {
            since: frames.confirmed + frame,
            copies,
        });
        frames.changes = found.filter(|m| m.since > since).collect();
        frames.note_end()?;
        if let Some(lost) = frames.lost() {
            frames.end.set_now(lost, frames.end.offset())?; // It may not be on disk yet.
        }
        Ok(frames)
    }

    /// Who has the copies for certain, and since when.
    pub fn confirmed_members(&self) -> &Members {
        self.vote.members()
    }

    /// Who has the copies, going by the last frame that says so. That counts as soon as the frame is in the
    /// log, whether or not it is confirmed. If it gets cut off, those before it count again.
    pub fn copies(&self) -> &Copies {
        let last = self.changes.last();
        &last.unwrap_or(self.confirmed_members()).copies
    }

    /// The changes of [`Self::copies`] since the last call, one by one.
    pub fn take_steps(&mut self) -> Vec<Copies> {
        std::mem::take(&mut self.steps)
    }

    /// Must be called when a frame is confirmed. If it says who has the copies, that is on disk before
    /// this returns.
    pub fn confirm(&mut self, index: u64) -> Result<Option<Members>, StorageError> {
        if self.changes.first().is_none_or(|m| m.since > index) {
            return Ok(None);
        }
        let members = self.changes.remove(0);
        self.vote.set_members(members.clone())?;
        Ok(Some(members))
    }

    /// The end of the log that this copy once had, if it doesn't have as much now. It may have told the others
    /// that it has all of that.
    pub fn lost(&self) -> Option<End> {
        Some(self.end.end()).filter(|end| *end > self.own_end())
    }

    /// Notes that this copy once had a log that went up to here.
    pub fn set_lost(&mut self, end: End) -> io::Result<()> {
        self.end.set_now(end.max(self.end.end()), self.end.offset())
    }

    fn own_end(&self) -> End {
        End {
            term: self.last_term(),
            frames: self.count,
        }
    }

    /// Must be called before the others hear of new frames.
    ///
    /// If something was lost, it is back once the log ends there or later. All frames are from leaders who
    /// were elected without the vote of this copy. So they have everything that it may have helped to
    /// confirm, and the frames came in order. This is also true if the last one is from a later term.
    fn note_end(&mut self) -> io::Result<()> {
        if self.lost().is_none() {
            self.end.set(self.own_end(), self.log.position().offset)?;
            if self.may_have_saved {
                forget_saved(self.vote.directory(), self.vote.identity())?;
                self.may_have_saved = false;
            }
        }
        Ok(())
    }

    fn note(&mut self, offset: u64, term: Epoch) {
        if self.count.is_multiple_of(MARK_EVERY) {
            self.marks.push(offset);
        }
        self.count += 1;
        if self.terms.last().is_none_or(|(last, _)| *last != term) {
            self.terms.push((term, self.count));
        }
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn confirmed(&self) -> u64 {
        self.confirmed
    }

    pub fn last_term(&self) -> Epoch {
        self.terms.last().map_or(Epoch::ZERO, |(term, _)| *term)
    }

    pub fn vote(&self) -> Vote {
        self.vote.vote()
    }

    pub fn set_vote(&mut self, vote: Vote) -> Result<(), StorageError> {
        self.vote.set(vote)
    }

    /// The byte where a frame starts.
    fn offset(&self, index: u64) -> Result<u64, StorageError> {
        assert!(
            (1..=self.count).contains(&index),
            "there is no frame {index}"
        );
        let mut offset = self.marks[((index - 1) / MARK_EVERY) as usize];
        for _ in 0..(index - 1) % MARK_EVERY {
            offset += self.log.frame_at(offset)?.0;
        }
        Ok(offset)
    }

    pub fn frame(&self, index: u64) -> Result<Vec<u8>, StorageError> {
        self.log.frame(self.offset(index)?)
    }

    /// The number of the last frame before a position, which must be one between two frames.
    pub fn count_before(&self, position: LogPosition) -> Result<u64, StorageError> {
        let mark = self.marks.partition_point(|mark| *mark < position.offset);
        let Some(mark) = mark.checked_sub(1) else {
            return Ok(0);
        };
        let (mut index, mut offset) = (mark as u64 * MARK_EVERY, self.marks[mark]);
        while offset < position.offset {
            offset += self.log.frame_at(offset)?.0;
            index += 1;
        }
        Ok(index)
    }

    /// Writes entries, and returns once they are on disk. They replace those that have the same number
    /// and all that follow.
    pub fn append(&mut self, entries: &[Entry]) -> Result<(), StorageError> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        if first.index <= self.count {
            self.cut(first.index - 1)?;
        }
        for entry in entries {
            assert_eq!(entry.index, self.count + 1, "entries have no gaps");
            let own;
            let frame = match &entry.data[..] {
                // Raft begins each term with an entry that has nothing in it.
                [] => {
                    own = self.log.leader_frame(Epoch::new(entry.term));
                    &own
                }
                frame => frame,
            };
            let offset = self.log.position().offset;
            let mut found = Changes::default();
            self.log.append_frame(frame, &mut found)?;
            self.note(offset, Epoch::new(entry.term));
            if let Some((_, copies)) = found.changes.pop()
                && entry.index > self.confirmed_members().since
            {
                self.steps.push(copies.clone());
                self.changes.push(Members {
                    since: entry.index,
                    copies,
                });
            }
        }
        Ok(self.note_end()?)
    }

    fn cut(&mut self, count: u64) -> Result<(), StorageError> {
        if self.lost().is_none() {
            // Before the frames go, or else they could look lost after a crash.
            let term = self.term_of(count);
            let end = End {
                term,
                frames: count,
            };
            self.end.set_now(end, 0)?;
        }
        let last = match count {
            0 => None,
            count => Some(self.offset(count)?),
        };
        self.log.cut(last)?;
        self.count = count;
        self.marks.truncate(count.div_ceil(MARK_EVERY) as usize);
        self.terms.retain(|(_, first)| *first <= count);
        if self.changes.last().is_some_and(|m| m.since > count) {
            self.changes.retain(|m| m.since <= count);
            self.steps.push(self.copies().clone());
        }
        Ok(())
    }

    /// The first failure of a read by Raft since the last call.
    pub fn take_failure(&self) -> Option<StorageError> {
        self.failure.borrow_mut().take()
    }

    /// The frames from `low` on and before `high`, as many as fit, but at least one.
    pub fn entries_to_send(
        &self,
        low: u64,
        high: u64,
        max_size: Option<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        let mut entries = Vec::<Entry>::new();
        let mut size = 0;
        let mut offset = self.offset(low)?;
        for index in low..high {
            let data = self.log.frame(offset)?;
            size += data.len() as u64;
            if !entries.is_empty() && max_size.is_some_and(|max| size > max) {
                break;
            }
            offset += data.len() as u64;
            entries.push(Entry {
                index,
                term: self.term_of(index).get(),
                data,
                ..Entry::default()
            });
        }
        Ok(entries)
    }

    pub fn term_of(&self, index: u64) -> Epoch {
        let after = self.terms.partition_point(|(_, first)| *first <= index);
        after
            .checked_sub(1)
            .map_or(Epoch::ZERO, |i| self.terms[i].0)
    }
}

impl<S: Storage> raft::Storage for Frames<S> {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let vote = self.vote();
        // The log can have a higher term only if it is from before there were copies. That also goes for what was
        // lost. This copy must not begin a term again that it had frames of.
        let known = self.own_end().max(self.end.end()).term;
        let hard_state = HardState {
            term: vote.term.max(known).get(),
            vote: if vote.term < known { 0 } else { vote.to },
            commit: self.confirmed,
        };
        let members = self.copies();
        let ids = |nodes: &[u16]| nodes.iter().map(|node| u64::from(*node)).collect();
        let conf_state = ConfState {
            voters: ids(&members.voters),
            learners: ids(&members.joining),
            ..ConfState::default()
        };
        Ok(RaftState::new(hard_state, conf_state))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        // In all other cases Raft only wants to know which entries there are. It panics if that fails.
        // `Replica` reads the frames itself when it applies them.
        if !context.can_async() {
            let entry = |index| Entry {
                index,
                term: self.term_of(index).get(),
                ..Entry::default()
            };
            return Ok((low..high).map(entry).collect());
        }
        let entries = self.entries_to_send(low, high, max_size.into());
        entries.map_err(|e| {
            self.failure.borrow_mut().get_or_insert(e);
            raft::Error::Store(raft::StorageError::LogTemporarilyUnavailable)
        })
    }

    fn term(&self, index: u64) -> raft::Result<u64> {
        if index > self.count {
            return Err(raft::Error::Store(raft::StorageError::Unavailable));
        }
        Ok(self.term_of(index).get())
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.count)
    }

    /// Never needed, because the log has everything since the beginning.
    fn snapshot(&self, _: u64, _: u64) -> raft::Result<Snapshot> {
        let error = raft::StorageError::SnapshotTemporarilyUnavailable;
        Err(raft::Error::Store(error))
    }
}

#[cfg(test)]
mod tests {
    use raft::Storage as _;

    use super::*;
    use crate::numbers::ShardCount;
    use crate::sim::{MemDirectory, MemDisk};
    use crate::types::ShardId;

    const ID: LogIdentity = LogIdentity {
        database: 42,
        shard: ShardId(1),
        shard_count: ShardCount::new(4).unwrap(),
    };

    fn empty_log() -> MemDisk {
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        disk
    }

    fn open(disk: &MemDisk, confirmed: Option<LogPosition>) -> Frames<MemDisk> {
        let vote = VoteFile::create(
            Box::new(MemDirectory::default()),
            ID,
            Vote::default(),
            Members::default(),
        );
        Frames::open(disk.clone(), &ID, confirmed, vote.unwrap()).unwrap()
    }

    fn entry(index: u64, term: u64) -> Entry {
        Entry {
            index,
            term,
            ..Entry::default()
        }
    }

    /// A leader may have other frames. Those that go because of that aren't lost, even if a crash comes before
    /// the new ones are there. But those that are gone without a reason are.
    #[test]
    fn only_what_nobody_has_cut_off_is_lost() {
        let (disk, directory) = (empty_log(), MemDirectory::default());
        let own = Box::new(directory.clone());
        VoteFile::create(own, ID, Vote::default(), Members::default()).unwrap();
        let open = || {
            let vote = VoteFile::open(Box::new(directory.clone()), ID, &[]).unwrap();
            Frames::open(disk.clone(), &ID, None, vote).unwrap()
        };
        let mut frames = open();
        frames
            .append(&[entry(1, 1), entry(2, 1), entry(3, 1)])
            .unwrap();
        frames.cut(2).unwrap();
        let frames = open();
        assert_eq!((frames.count(), frames.lost()), (2, None));
        disk.cut(frames.offset(1).unwrap() as usize);
        let mut frames = open();
        assert_eq!(frames.count(), 0);
        assert_eq!(
            frames.lost(),
            Some(End {
                term: Epoch::FIRST,
                frames: 2
            })
        );
        // Another leader never had them.
        frames.append(&[entry(1, 2)]).unwrap();
        assert_eq!(frames.lost(), None);
    }

    /// Replaces the end of a log again and again, by something longer or shorter.
    #[test]
    fn a_log_has_what_was_written_last() {
        let disk = empty_log();
        let mut frames = open(&disk, None);
        let mut terms = Vec::new();
        for round in 1..200_u64 {
            let keep = (round * 7919 % 23).min(terms.len() as u64);
            terms.truncate(keep as usize);
            let new: Vec<_> = (0..1 + round % 5)
                .map(|n| entry(keep + 1 + n, round + n / 3))
                .collect();
            terms.extend(new.iter().map(|e| e.term));
            frames.append(&new).unwrap();

            let reopened = open(&disk, None);
            let copy = empty_log();
            let mut other = open(&copy, None);
            for frames in [&frames, &reopened] {
                assert_eq!(frames.last_index().unwrap(), terms.len() as u64);
                assert_eq!(frames.last_term().get(), *terms.last().unwrap());
                assert_eq!(frames.term(0).unwrap(), 0);
                for (index, term) in (1..).zip(&terms) {
                    assert_eq!(frames.term(index).unwrap(), *term);
                }
                assert!(frames.term(terms.len() as u64 + 1).is_err());
            }
            // Another copy gets the same bytes, a few frames at a time.
            while other.count() < frames.count() {
                let (low, high) = (other.count() + 1, frames.count() + 1);
                let size = Some(1 + round % 300);
                other
                    .append(&frames.entries_to_send(low, high, size).unwrap())
                    .unwrap();
                let position = other.log.position();
                assert_eq!(frames.count_before(position).unwrap(), other.count());
                // With a store that ends there, only the frames before are known to be confirmed.
                assert_eq!(open(&disk, Some(position)).confirmed(), other.count());
            }
            assert_eq!(copy.bytes(), disk.bytes());
        }
    }

    #[test]
    fn frames_that_do_not_belong_here_are_refused() {
        let disk = empty_log();
        let mut frames = open(&disk, None);
        frames.append(&[entry(1, 1), entry(2, 1)]).unwrap();
        let good = Entry {
            data: frames.frame(2).unwrap(),
            ..entry(2, 1)
        };
        let copy = empty_log();
        let mut other = open(&copy, None);
        let first = Entry {
            index: 1,
            ..good.clone()
        };
        assert!(other.append(&[first]).is_err(), "one is missing before it");

        let mut other = open(&copy, None);
        other.append(&[entry(1, 1)]).unwrap();
        let before = copy.bytes();
        for at in 0..good.data.len() {
            let mut data = good.data.to_vec();
            data[at] ^= 1;
            let damaged = Entry {
                data,
                ..good.clone()
            };
            assert!(open(&copy, None).append(&[damaged]).is_err(), "byte {at}");
            assert_eq!(copy.bytes(), before);
        }
        other.append(&[good]).unwrap();
        assert_eq!(copy.bytes(), disk.bytes());
    }
}
