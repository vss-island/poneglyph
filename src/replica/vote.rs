//! What a copy must not forget, and what isn't in its log or can't be read there early enough.
//!
//! The first part is what it has promised to the others: the highest term that it knows, and whom it has
//! voted for in that term. It must be on disk before the others hear of it. A copy that forgets its vote could
//! give another one to somebody else, and then there could be two leaders in one term.
//!
//! The second part is which nodes have the copies. Changes of that are in the log, but the copy must know
//! whom to count before it can find out what in the log is confirmed.
//!
//! The vote is not in the log, because the log only has what a leader wrote. Nor is any of this in the
//! store, because that can be deleted and made again from the log. `docs/log-format.md` describes the file.

use std::io;

use serde::{Deserialize, Serialize};

use crate::log::LogIdentity;
use crate::numbers::Epoch;
use crate::record::{Copies, take};
use crate::storage::{Directory, StorageError};
use crate::types::ShardId;

const MAGIC: [u8; 8] = *b"PONEGVOT";
const VERSION: u32 = 2;
/// Without the nodes that have the copies.
const OLD_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Vote {
    pub term: Epoch,
    /// The number of the copy, or 0 for nobody.
    pub to: u64,
}

/// Who has the copies, as of some frame.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Members {
    /// The number of the confirmed frame that says so, or 0 if they are the first ones. Everything about
    /// this in earlier frames is out of date.
    pub since: u64,
    pub copies: Copies,
}

pub(crate) struct VoteFile {
    /// Where the log is.
    directory: Box<dyn Directory>,
    identity: LogIdentity,
    vote: Vote,
    members: Members,
}

/// The name of a file next to the log of a shard.
pub(super) fn file_name(shard: ShardId, kind: &str) -> String {
    format!("shard-{:05}.{kind}", shard.0)
}

fn name(shard: ShardId) -> String {
    file_name(shard, "vote")
}

impl VoteFile {
    /// Must be done once for each new copy, before it takes part.
    pub fn create(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
        vote: Vote,
        members: Members,
    ) -> Result<Self, StorageError> {
        let mut file = Self {
            directory,
            identity,
            vote,
            members,
        };
        file.write()?;
        Ok(file)
    }

    /// For a node that a leader has just let join. `term` and `members` are what the leader said.
    ///
    /// The file stays when a copy is deleted, so there can be one from an earlier copy. That has votes that
    /// must not be forgotten. And if the leader has been replaced without knowing it, it may not know
    /// either that this node had the copy and lost it again. Then this fails.
    ///
    /// If that file is damaged, the votes are forgotten. That is harmless, because a majority without this
    /// node has confirmed that its copy doesn't count. So nobody who doesn't know that can win an election
    /// any more, and for all others the earlier votes of this node don't count either.
    pub fn join(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
        term: Epoch,
        members: Members,
    ) -> Result<Self, StorageError> {
        let mut vote = Vote { term, to: 0 };
        if directory.list()?.contains(&name(identity.shard)) {
            match read(&*directory, &identity, &[]) {
                // If they are the same, a crash came before the copy was there.
                Ok((_, old)) if old.since >= members.since && old != members => {
                    let detail = "the leader doesn't know the newest state of the copies";
                    return Err(StorageError::Io(io::Error::other(detail)));
                }
                Ok((old, _)) if old.term >= term => vote = old,
                Ok(_) | Err(StorageError::Corrupt(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Self::create(directory, identity, vote, members)
    }

    /// What the file says about who has the copies, or `None` if there is no file. There is one also if
    /// the copy here was deleted.
    pub fn known_members(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
        first: &[u16],
    ) -> Result<Option<Members>, StorageError> {
        if !directory.list()?.contains(&name(identity.shard)) {
            return Ok(None);
        }
        Ok(Some(read(&*directory, &identity, first)?.1))
    }

    /// `first` are the nodes that have had the copies since the beginning. They only count if the file
    /// is from a version that didn't write that down.
    pub fn open(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
        first: &[u16],
    ) -> Result<Self, StorageError> {
        let (vote, members) = read(&*directory, &identity, first)?;
        Ok(Self {
            directory,
            identity,
            vote,
            members,
        })
    }

    pub fn identity(&self) -> &LogIdentity {
        &self.identity
    }

    /// Where the file is.
    pub fn directory(&self) -> &dyn Directory {
        &*self.directory
    }

    pub fn vote(&self) -> Vote {
        self.vote
    }

    /// Returns once the vote is on disk. After an error the copy must stop.
    pub fn set(&mut self, vote: Vote) -> Result<(), StorageError> {
        self.vote = vote;
        self.write()
    }

    pub fn members(&self) -> &Members {
        &self.members
    }

    /// Like [`Self::set`].
    pub fn set_members(&mut self, members: Members) -> Result<(), StorageError> {
        self.members = members;
        self.write()
    }

    fn write(&mut self) -> Result<(), StorageError> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.identity.database.to_le_bytes());
        out.extend(self.identity.shard.0.to_le_bytes());
        out.extend(self.vote.term.to_le_bytes());
        out.extend(self.vote.to.to_le_bytes());
        out.extend(self.members.since.to_le_bytes());
        self.members.copies.encode(&mut out);
        out.extend(crc32fast::hash(&out).to_le_bytes());

        let name = name(self.identity.shard);
        let temporary = format!("{name}.tmp");
        let mut file = self.directory.create(&temporary)?;
        file.append(&out)?;
        file.sync()?;
        // As with any file that is replaced: otherwise a crash could keep the new name without it.
        self.directory.sync()?;
        self.directory.rename(&temporary, &name)?;
        self.directory.sync()?;
        Ok(())
    }
}

fn read(
    directory: &dyn Directory,
    identity: &LogIdentity,
    first: &[u16],
) -> Result<(Vote, Members), StorageError> {
    let name = name(identity.shard);
    let wrong = |detail| StorageError::Corrupt(format!("{name} {detail}"));
    // It is only ever replaced as a whole, so it can't be missing or cut short after a crash.
    if !directory.list()?.contains(&name) {
        return Err(wrong(
            "is missing, so this copy may have forgotten its vote",
        ));
    }
    // A killed process can leave a vote whose new name was never synced. Sync before relying on it,
    // or a later power loss could bring the vote before it back.
    directory.sync()?;
    let file = directory.open(&name)?;
    let mut bytes = vec![0; file.len()? as usize];
    file.read_exact_at(0, &mut bytes)?;
    let content = bytes.split_last_chunk::<4>();
    let content = content.filter(|(c, crc)| crc32fast::hash(c) == u32::from_le_bytes(**crc));
    let (mut input, _) = content.ok_or_else(|| wrong("is damaged"))?;
    let input = &mut input;
    let (magic, version) = (take(input), take(input).map(u32::from_le_bytes));
    if magic != Some(MAGIC) || ![Some(OLD_VERSION), Some(VERSION)].contains(&version) {
        // It may be from a newer version, so nobody should take it for damaged.
        let detail = format!("{name} has a format that is not supported");
        return Err(StorageError::Io(io::Error::other(detail)));
    }
    let owner = (take(input), take(input));
    if owner
        != (
            Some(identity.database.to_le_bytes()),
            Some(identity.shard.0.to_le_bytes()),
        )
    {
        return Err(wrong("belongs to another shard or database"));
    }
    let (term, to) = (take(input), take(input));
    let members = match version {
        Some(OLD_VERSION) => Some(Members {
            since: 0,
            copies: Copies::only(first),
        }),
        _ => take_members(input),
    };
    let (Some(term), Some(to), Some(members), []) = (term, to, members, *input) else {
        return Err(wrong("has the wrong length"));
    };
    let vote = Vote {
        term: Epoch::from_le_bytes(term),
        to: u64::from_le_bytes(to),
    };
    Ok((vote, members))
}

fn take_members(input: &mut &[u8]) -> Option<Members> {
    Some(Members {
        since: u64::from_le_bytes(take(input)?),
        copies: Copies::decode(input)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numbers::ShardCount;
    use crate::sim::MemDirectory;

    const ID: LogIdentity = LogIdentity {
        database: 42,
        shard: ShardId(7),
        shard_count: ShardCount::new(9).unwrap(),
    };

    #[test]
    fn a_vote_is_never_forgotten_or_mistaken() {
        let members = Members {
            since: 77,
            copies: Copies {
                voters: vec![1, 3, 4],
                joining: vec![5],
            },
        };
        let directory = MemDirectory::default();
        let open = |directory: &MemDirectory, identity| {
            VoteFile::open(Box::new(directory.clone()), identity, &[8]).map(|file| file.vote())
        };
        assert!(open(&directory, ID).is_err(), "it is missing");
        let mut file = VoteFile::create(
            Box::new(directory.clone()),
            ID,
            Vote::default(),
            members.clone(),
        )
        .unwrap();
        assert_eq!(open(&directory, ID).unwrap(), Vote::default());

        // Whatever a crash interrupts, one of the two is there.
        let votes = [
            Vote {
                term: Epoch::FIRST,
                to: 3,
            },
            Vote {
                term: Epoch::new(9),
                to: 0,
            },
        ];
        file.set(votes[0]).unwrap();
        let before = directory.contents();
        let all = VoteFile::open(Box::new(directory.clone()), ID, &[8]).unwrap();
        assert_eq!(all.members(), &members);
        let set = |operations| {
            let directory = MemDirectory::with_contents(before.clone());
            let mut file = VoteFile::open(Box::new(directory.clone()), ID, &[8]).unwrap();
            directory.fail_after(Some(operations));
            let result = file.set(votes[1]);
            directory.fail_after(None);
            (directory, result.is_ok())
        };
        for operations in 1.. {
            let mut is_done = false;
            for seed in 0..20 {
                let (directory, is_set) = set(operations);
                directory.lose_power_with(seed);
                let found = open(&directory, ID).unwrap();
                assert!(votes.contains(&found));
                assert!(!is_set || found == votes[1]);
                is_done = is_set;

                // If only the process was killed, the copy goes on with what it finds. A later power loss
                // must not take that back.
                let (directory, _) = set(operations);
                let found = open(&directory, ID).unwrap();
                directory.lose_power_with(seed);
                assert_eq!(open(&directory, ID).unwrap(), found);
            }
            if is_done {
                break;
            }
        }

        let other = LogIdentity {
            shard: ShardId(8),
            ..ID
        };
        let mut renamed = before.clone();
        let bytes = renamed[&name(ID.shard)].clone();
        renamed.insert(name(other.shard), bytes.clone());
        assert!(open(&MemDirectory::with_contents(renamed), other).is_err());
        for at in 0..bytes.len() {
            let mut damaged = before.clone();
            damaged.get_mut(&name(ID.shard)).unwrap()[at] ^= 1;
            assert!(
                open(&MemDirectory::with_contents(damaged), ID).is_err(),
                "byte {at}"
            );
        }
    }

    #[test]
    fn a_node_that_joins_again_remembers_the_last_time() {
        let directory = MemDirectory::default();
        let members = |since, joining: &[u16]| Members {
            since,
            copies: Copies {
                voters: vec![1, 2, 3],
                joining: joining.into(),
            },
        };
        let join = |term, members| {
            let own = Box::new(directory.clone());
            VoteFile::join(own, ID, term, members).map(|file| file.vote())
        };
        // A crash can come before the node has its other files. Then it joins once more.
        for _ in 0..2 {
            let vote = join(Epoch::new(5), members(10, &[4])).unwrap();
            assert_eq!(
                vote,
                Vote {
                    term: Epoch::new(5),
                    to: 0
                }
            );
        }
        let mut file = VoteFile::open(Box::new(directory.clone()), ID, &[]).unwrap();
        let voted = Vote {
            term: Epoch::new(7),
            to: 2,
        };
        file.set(voted).unwrap();
        file.set_members(members(20, &[])).unwrap();
        for since in [10, 19, 20] {
            let old = join(Epoch::new(9), members(since, &[4]));
            assert!(old.is_err(), "the leader doesn't know that this node left");
        }
        for term in [6, 7] {
            assert_eq!(
                join(Epoch::new(term), members(20 + term, &[4])).unwrap(),
                voted
            );
        }
        let later = join(Epoch::new(8), members(30, &[4])).unwrap();
        assert_eq!(
            later,
            Vote {
                term: Epoch::new(8),
                to: 0
            }
        );

        let mut files = directory.contents();
        files.get_mut(&name(ID.shard)).unwrap()[30] ^= 1;
        let damaged = Box::new(MemDirectory::with_contents(files));
        let file = VoteFile::join(damaged, ID, Epoch::new(9), members(30, &[4])).unwrap();
        assert_eq!(
            file.vote(),
            Vote {
                term: Epoch::new(9),
                to: 0
            }
        );
    }

    #[test]
    fn a_file_without_the_copies_can_be_read() {
        let directory = MemDirectory::default();
        let vote = Vote {
            term: Epoch::new(5),
            to: 2,
        };
        let own = Box::new(directory.clone());
        VoteFile::create(own, ID, vote, Members::default()).unwrap();
        let mut files = directory.contents();
        let bytes = files.get_mut(&name(ID.shard)).unwrap();
        bytes.truncate(46);
        bytes[8] = 1;
        bytes.extend(crc32fast::hash(bytes).to_le_bytes());
        let directory = Box::new(MemDirectory::with_contents(files));
        let file = VoteFile::open(directory, ID, &[2, 3, 4]).unwrap();
        assert_eq!(file.vote(), vote);
        assert_eq!(file.members().since, 0);
        assert_eq!(file.members().copies.voters, [2, 3, 4]);
    }
}
