//! What a copy has promised to the others: the highest term that it knows, and whom it has voted for
//! in that term. It must be on disk before the others hear of it. A copy that forgets its vote could
//! give another one to somebody else, and then there could be two leaders in one term.
//!
//! This is not in the log, because the log only has what a leader wrote. Nor is it in the store, because
//! that can be deleted and made again from the log. `docs/log-format.md` describes the file.

use crate::log::LogIdentity;
use crate::record::take;
use crate::storage::{Directory, StorageError};
use crate::types::ShardId;

const MAGIC: [u8; 8] = *b"PONEGVOT";
const VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Vote {
    pub term: u64,
    /// The number of the copy, or 0 for nobody.
    pub to: u64,
}

pub(crate) struct VoteFile {
    /// Where the log is.
    directory: Box<dyn Directory>,
    identity: LogIdentity,
    vote: Vote,
}

fn name(shard: ShardId) -> String {
    format!("shard-{:05}.vote", shard.0)
}

impl VoteFile {
    /// Must be done once for each new copy, before it takes part.
    pub fn create(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
    ) -> Result<Self, StorageError> {
        let mut file = Self {
            directory,
            identity,
            vote: Vote::default(),
        };
        file.set(Vote::default())?;
        Ok(file)
    }

    pub fn open(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
    ) -> Result<Self, StorageError> {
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
        if take(input) != Some(MAGIC) || take(input) != Some(VERSION.to_le_bytes()) {
            return Err(wrong("has a format that is not supported"));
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
        let (Some(term), Some(to), []) = (take(input), take(input), *input) else {
            return Err(wrong("has the wrong length"));
        };
        let vote = Vote {
            term: u64::from_le_bytes(term),
            to: u64::from_le_bytes(to),
        };
        Ok(Self {
            directory,
            identity,
            vote,
        })
    }

    pub fn vote(&self) -> Vote {
        self.vote
    }

    /// Returns once the vote is on disk. After an error the copy must stop.
    pub fn set(&mut self, vote: Vote) -> Result<(), StorageError> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.identity.database.to_le_bytes());
        out.extend(self.identity.shard.0.to_le_bytes());
        out.extend(vote.term.to_le_bytes());
        out.extend(vote.to.to_le_bytes());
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
        self.vote = vote;
        Ok(())
    }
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
        let directory = MemDirectory::default();
        let open = |directory: &MemDirectory, identity| {
            VoteFile::open(Box::new(directory.clone()), identity).map(|file| file.vote())
        };
        assert!(open(&directory, ID).is_err(), "it is missing");
        let mut file = VoteFile::create(Box::new(directory.clone()), ID).unwrap();
        assert_eq!(open(&directory, ID).unwrap(), Vote::default());

        // Whatever a crash interrupts, one of the two is there.
        let votes = [Vote { term: 1, to: 3 }, Vote { term: 9, to: 0 }];
        file.set(votes[0]).unwrap();
        let before = directory.contents();
        for operations in 1.. {
            let directory = MemDirectory::with_contents(before.clone());
            let mut file = VoteFile::open(Box::new(directory.clone()), ID).unwrap();
            directory.fail_after(Some(operations));
            let result = file.set(votes[1]);
            directory.fail_after(None);
            for seed in 0..20 {
                directory.lose_power_with(seed);
            }
            let found = open(&directory, ID).unwrap();
            assert!(votes.contains(&found));
            if result.is_ok() {
                assert_eq!(found, votes[1]);
                break;
            }
            // If only the process was killed, the copy goes on with what it finds. A later power loss
            // must not take that back.
            for seed in 0..20 {
                let directory = MemDirectory::with_contents(before.clone());
                let mut file = VoteFile::open(Box::new(directory.clone()), ID).unwrap();
                directory.fail_after(Some(operations));
                assert!(file.set(votes[1]).is_err());
                directory.fail_after(None);
                let found = open(&directory, ID).unwrap();
                directory.lose_power_with(seed);
                assert_eq!(open(&directory, ID).unwrap(), found);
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
}
