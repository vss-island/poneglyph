//! Makes the files of a copy usable again after some of them were damaged, if the other copies have what
//! is missing. Then the leader sends it.
//!
//! The log is cut off where the damage begins. [`EndFile`] remembers how far it went, so the copy elects
//! nobody who may lack what it has lost. What is cut off is kept in another file until the copy has it all
//! again, because it may be the last one, if other copies are damaged elsewhere.
//!
//! The store is thrown away if it can't be read or is ahead of the log, because it can be made again.

use std::io;

use super::end::{End, EndFile};
use super::vote::{VoteFile, file_name};
use super::{OpenDirectory, Replica, Settings};
use crate::log::{Log, LogIdentity};
use crate::state::State;
use crate::storage::{Directory, Storage, StorageError};

const CHUNK: u64 = 1 << 20;

/// Where the files of a copy are.
pub(crate) struct Files<L> {
    /// Opens the log.
    pub log: L,
    /// The directory with the log and the votes.
    pub directory: OpenDirectory,
    pub store: OpenDirectory,
}

/// What can help a copy whose files are damaged, if the other copies are fine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Remedy {
    /// Opening it with a check of all files.
    Check,
    /// It may have forgotten its vote or what it has confirmed. So it must start again as a new copy, see
    /// [`Change::Rejoin`](super::Change).
    Rejoin,
}

/// Why a copy can't be opened, and what can be done about that.
pub(crate) type Failure = (StorageError, Option<Remedy>);

impl<S: Storage, L: Fn() -> Result<S, StorageError>> Files<L> {
    /// Opens a copy, and repairs its files if that is necessary and possible. With `check`, looks for
    /// damage also where opening it would not notice any.
    ///
    /// `first` is as for [`VoteFile::open`].
    pub fn open<T>(
        &self,
        settings: &Settings,
        first: &[u16],
        check: bool,
    ) -> Result<Replica<S, T>, Failure> {
        let vote = || {
            let directory = (self.directory)()?;
            VoteFile::open(directory, settings.identity, first)
        };
        let open = |vote| {
            let store = self.store.clone();
            Replica::open(settings.clone(), (self.log)()?, vote, store)
        };
        let forgotten = |e| match e {
            StorageError::Io(_) => (e, None),
            e => (e, Some(Remedy::Rejoin)),
        };
        let first_vote = vote().map_err(forgotten)?;
        let voters = &first_vote.members().copies.voters;
        let has_others = voters.iter().any(|node| u64::from(*node) != settings.id);
        if !check || !has_others {
            match open(first_vote) {
                Ok(replica) => return Ok(replica),
                Err(e) if !has_others || matches!(e, StorageError::Io(_)) => return Err((e, None)),
                Err(e) => eprintln!(
                    "the copy of shard {} on this node has to be repaired: {e}",
                    settings.identity.shard.0
                ),
            }
        }
        self.repair(&settings.identity).map_err(forgotten)?;
        vote().and_then(open).map_err(|e| (e, None))
    }

    /// Fails if nothing can be saved, except after [`StorageError::Io`].
    fn repair(&self, identity: &LogIdentity) -> Result<(), StorageError> {
        let files = (self.directory)()?;
        let damage = Log::find_damage((self.log)()?, identity)?;
        if let Some(damage) = damage {
            let mut log = (self.log)()?;
            save(&log, damage.offset, &*files, identity)?;
            let mut file = EndFile::open(&*files, *identity)?;
            // After a power loss, the file may not know about the last frames.
            let end = match damage.last {
                Some(last) if last.end > file.offset() => file.end().max(End {
                    term: last.epoch,
                    frames: last.number,
                }),
                _ => file.end(),
            };
            file.set_now(end, file.offset())?;
            log.truncate(damage.offset)?;
            log.sync()?;
        }
        // The amount of memory doesn't matter for this.
        let is_usable = match State::open((self.store)()?, identity, 1 << 20) {
            Ok((_, None)) => true,
            Ok((_, Some(store))) => damage.is_some_and(|damage| store.offset <= damage.offset),
            Err(StorageError::Io(e)) => return Err(e.into()),
            Err(_) => false,
        };
        if !is_usable {
            let store = (self.store)()?;
            for name in store.list()? {
                store.remove(&name)?;
            }
            store.sync()?;
        }
        Ok(())
    }
}

fn prefix(identity: &LogIdentity) -> String {
    file_name(identity.shard, "damaged-")
}

/// Copies the end of a log into a file of its own.
fn save(
    log: &impl Storage,
    from: u64,
    files: &dyn Directory,
    identity: &LogIdentity,
) -> io::Result<()> {
    let (mut offset, len) = (from, log.len()?);
    let name = format!("{}{from}", prefix(identity));
    // If the same place gets damaged again before the copy has everything, there is less after it than the
    // first time. A file that a crash has cut short is not longer than what is there now.
    if files.list()?.contains(&name) && files.open(&name)?.len()? > len - from {
        return Ok(());
    }
    let mut file = files.create(&name)?;
    let mut chunk = Vec::new();
    while offset < len {
        chunk.resize((len - offset).min(CHUNK) as usize, 0);
        log.read_exact_at(offset, &mut chunk)?;
        file.append(&chunk)?;
        offset += chunk.len() as u64;
    }
    file.sync()?;
    files.sync()
}

/// Deletes what says how far the log of a copy went, and what a repair has kept, once the log is gone. The
/// vote stays.
pub(crate) fn forget_log(files: &dyn Directory, identity: &LogIdentity) -> io::Result<()> {
    let end = file_name(identity.shard, "end");
    if files.list()?.contains(&end) {
        files.remove(&end)?;
    }
    forget_saved(files, identity)?;
    files.sync()
}

/// Deletes what a repair has kept.
pub(super) fn forget_saved(files: &dyn Directory, identity: &LogIdentity) -> io::Result<()> {
    let prefix = prefix(identity);
    for name in files.list()? {
        if name.starts_with(&prefix) {
            files.remove(&name)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::log::FILE_HEADER_LEN;
    use crate::numbers::ShardCount;
    use crate::record::Copies;
    use crate::replica::{Members, Vote};
    use crate::sim::{MemDirectory, MemDisk};
    use crate::types::ShardId;

    const ID: LogIdentity = LogIdentity {
        database: 42,
        shard: ShardId(0),
        shard_count: ShardCount::new(1).unwrap(),
    };

    #[test]
    fn a_single_copy_that_has_lost_frames_is_refused() {
        let (mut disk, files) = (MemDisk::default(), MemDirectory::default());
        Log::create(&mut disk, &ID).unwrap();
        let set_voters = |voters: &[u16]| {
            let members = Members {
                since: 0,
                copies: Copies::only(voters),
            };
            VoteFile::create(Box::new(files.clone()), ID, Vote::default(), members).unwrap();
        };
        let settings = Settings {
            identity: ID,
            id: 1,
            memory: 1 << 20,
            patience: None,
        };
        let open = |check| {
            let opener = |directory: MemDirectory| -> OpenDirectory {
                Arc::new(move || Ok(Box::new(directory.clone())))
            };
            let files = Files {
                log: || Ok(disk.clone()),
                directory: opener(files.clone()),
                store: opener(MemDirectory::default()),
            };
            files.open::<()>(&settings, &[], check)
        };
        set_voters(&[1]);
        let mut replica = open(false).ok().unwrap();
        replica.run(|_| panic!("there is nobody else")).unwrap();
        assert!(replica.shard().is_some(), "it leads");
        assert!(disk.bytes().len() > FILE_HEADER_LEN);
        drop(replica);
        assert!(open(false).is_ok());

        disk.cut(FILE_HEADER_LEN);
        for check in [false, true] {
            let result = open(check).err();
            assert!(matches!(result, Some((StorageError::Corrupt(_), None))));
        }
        // Others may have what is missing.
        set_voters(&[1, 2, 3]);
        assert!(open(false).ok().unwrap().has_lost());
        // The way out for the operator.
        set_voters(&[1]);
        files.clone().remove("shard-00000.end").unwrap();
        assert!(open(false).is_ok());
    }

    #[test]
    fn damage_in_the_same_place_keeps_what_was_saved_first() {
        let (mut disk, files) = (MemDisk::default(), MemDirectory::default());
        let saved = || files.contents()["shard-00000.damaged-2"].clone();
        for (log, expected) in [("abcd", "cd"), ("abcdef", "cdef"), ("abxy", "cdef")] {
            disk.cut(0);
            disk.append(log.as_bytes()).unwrap();
            save(&disk, 2, &files, &ID).unwrap();
            assert_eq!(saved(), expected.as_bytes());
        }
    }
}
