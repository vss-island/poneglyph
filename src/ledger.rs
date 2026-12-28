//! The public handle: it lays out the files, starts the shard actors and sends them requests.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::channel;

use crate::actor::{ActorSystem, ReplyTo};
use crate::log::{FILE_HEADER_LEN, Log, LogIdentity};
use crate::question::{Answer, Question};
use crate::shard::{Input, Shard, recover_all};
use crate::state::State;
use crate::storage::{FsDirectory, StorageError, sync_dir};
use crate::types::{
    Account, AccountBalance, AccountId, CommitReceipt, Error, PostedTransfer, Receipt, Reject,
    ShardId, ShardSummary, Totals, Transaction, Transfer, TransferId,
};

/// The manifest is a log header under this shard number. It is written last, so its presence
/// means that every shard's log was created. No shard can have this number, because the count is a
/// `u16` and numbering starts at zero.
const MANIFEST_SHARD: ShardId = ShardId(u16::MAX);

/// How much new data all shards together keep in memory before it goes to their stores, roughly. One
/// shard needs up to twice its part, because it takes in more while it writes.
const MEMORY: usize = 256 << 20;
/// A shard with more than this would take too long to restart, and to prepare what it writes.
const MAX_MEMORY_PER_SHARD: usize = 16 << 20;
const MIN_MEMORY_PER_SHARD: usize = 1 << 20;

/// An open ledger. Share it between threads by reference or in an `Arc`.
///
/// Every call returns after its effect is on disk. Requests that arrive together share one disk
/// sync, so throughput grows with the number of concurrent callers and with
/// [`transfer_many`](Self::transfer_many).
pub struct Ledger {
    /// Declared before the lock, so the actors stop before another process can get in.
    actors: ActorSystem,
    dir: PathBuf,
    _lock: File,
}

impl Ledger {
    /// Creates a ledger in `dir`. The number of shards can't be changed later, so choose more than
    /// you have machines: shards can move between machines but not split.
    pub fn create(dir: impl AsRef<Path>, shard_count: u16) -> Result<Self, Error> {
        let dir = dir.as_ref();
        if shard_count == 0 {
            return Err(Error::InvalidShardCount);
        }
        fs::create_dir_all(dir)?;
        let lock = lock(dir)?;
        let manifest = manifest_path(dir);
        if manifest.try_exists()? {
            return Err(Error::AlreadyExists(dir.into()));
        }

        refuse_existing_history(dir)?;

        let mut database = [0; 16];
        getrandom::fill(&mut database).map_err(io::Error::other)?;
        let database = u128::from_le_bytes(database);
        for shard in 0..shard_count {
            let path = log_path(dir, ShardId(shard));
            let mut file = File::create(&path)?;
            Log::create(
                &mut file,
                &LogIdentity {
                    database,
                    shard: ShardId(shard),
                    shard_count,
                },
            )?;
        }
        sync_dir(dir)?;

        let tmp = dir.join("MANIFEST.tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(
            &LogIdentity {
                database,
                shard: MANIFEST_SHARD,
                shard_count,
            }
            .encode(),
        )?;
        file.sync_all()?;
        fs::rename(&tmp, &manifest)?;
        sync_dir(dir)?;
        if let Some(parent) = fs::canonicalize(dir)?.parent() {
            sync_dir(parent)?;
        }
        Self::start(dir, lock, None)
    }

    /// Opens an existing ledger. Anything that a crash interrupted is finished before this returns.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_in(dir.as_ref(), None)
    }

    /// Like [`Ledger::open`], but each shard keeps only about this many bytes of new data in memory.
    /// No answer depends on it. With very little, a test reaches the code for data on disk soon.
    pub fn open_with_memory(dir: impl AsRef<Path>, bytes_per_shard: usize) -> Result<Self, Error> {
        Self::open_in(dir.as_ref(), Some(bytes_per_shard))
    }

    fn open_in(dir: &Path, memory: Option<usize>) -> Result<Self, Error> {
        if !manifest_path(dir).try_exists()? {
            return Err(Error::NotFound(dir.into()));
        }
        let lock = lock(dir)?;
        Self::start(dir, lock, memory)
    }

    fn start(dir: &Path, lock: File, memory: Option<usize>) -> Result<Self, Error> {
        let path = manifest_path(dir);
        let manifest = fs::read(&path)?
            .as_slice()
            .try_into()
            .map_err(|_| "it has the wrong size".to_string())
            .and_then(LogIdentity::decode)
            .and_then(|m| {
                if m.shard == MANIFEST_SHARD && m.shard_count > 0 {
                    Ok(m)
                } else {
                    Err("it is not a ledger's manifest".into())
                }
            })
            .map_err(|detail| Error::Corrupt { path, detail })?;

        // Open every log before starting any thread, so a damaged one leaves nothing running.
        let mut shards = Vec::new();
        let memory = memory.unwrap_or_else(|| {
            let part = MEMORY / usize::from(manifest.shard_count);
            part.clamp(MIN_MEMORY_PER_SHARD, MAX_MEMORY_PER_SHARD)
        });
        for shard in 0..manifest.shard_count {
            let path = log_path(dir, ShardId(shard));
            let identity = LogIdentity {
                shard: ShardId(shard),
                ..manifest
            };
            let file = match OpenOptions::new().read(true).write(true).open(&path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Err(Error::Corrupt {
                        path,
                        detail: "the shard's log is missing".into(),
                    });
                }
                other => other?,
            };
            let directory = FsDirectory::open(store_path(dir, identity.shard))?;
            let shard = Shard::open(file, Box::new(directory), &identity, memory);
            shards.push(shard.map_err(|e| storage_error(dir, identity.shard, e))?);
        }
        recover_all(&mut shards).map_err(|(i, e)| storage_error(dir, ShardId(i as u16), e))?;

        Ok(Self {
            actors: ActorSystem::start(shards)?,
            dir: dir.into(),
            _lock: lock,
        })
    }

    pub fn shard_count(&self) -> u16 {
        self.actors.len() as u16
    }

    /// The shard that an account id belongs to, whether or not the account exists.
    pub fn shard_of(&self, id: AccountId) -> ShardId {
        id.shard(self.shard_count())
    }

    /// Makes every change in the transaction at the same moment, or none of them.
    ///
    /// Sending the same transaction again is safe. Changes that were already made are reported as
    /// duplicates and not made again, whichever transaction made them.
    pub fn commit(&self, transaction: Transaction) -> Result<CommitReceipt, Error> {
        self.commit_many(vec![transaction]).pop().unwrap()
    }

    /// Opens an account on the shard that its id belongs to. Repeating the same call is harmless.
    pub fn open_account(&self, account: Account) -> Result<(), Error> {
        let mut transaction = Transaction::new();
        transaction.open_account(account);
        self.commit(transaction).map(drop)
    }

    /// Posts a transfer, or finds that it was already posted.
    pub fn transfer(&self, transfer: Transfer) -> Result<Receipt, Error> {
        self.transfer_many(&[transfer]).pop().unwrap()
    }

    /// Posts independent transfers together, which is much faster than one at a time. Results are
    /// in the order of `transfers`, and one that fails does not stop the others. To post them all
    /// or not at all, use [`commit`](Self::commit).
    pub fn transfer_many(&self, transfers: &[Transfer]) -> Vec<Result<Receipt, Error>> {
        let transactions = transfers.iter().map(|transfer| {
            let mut transaction = Transaction::new();
            transaction.transfer(*transfer);
            transaction
        });
        let results = self.commit_many(transactions.collect());
        results
            .into_iter()
            .map(|result| {
                result.map(|receipt| Receipt {
                    posted_at: receipt.posted_at,
                    duplicate: !receipt.duplicates.is_empty(),
                })
            })
            .collect()
    }

    fn commit_many(&self, transactions: Vec<Transaction>) -> Vec<Result<CommitReceipt, Error>> {
        let (channel, replies) = channel();
        let mut shards = Vec::new();
        for (index, transaction) in transactions.into_iter().enumerate() {
            let shard = transaction.coordinator(self.shard_count());
            shards.push(shard);
            let reply_to = ReplyTo {
                index,
                channel: channel.clone(),
            };
            let input = Input::Commit {
                reply_to,
                transaction,
            };
            self.actors.send(shard, input);
        }
        drop(channel);
        let mut results: Vec<_> = shards.iter().map(|_| None).collect();
        // Ends when every shard has replied or dropped its copy of the channel.
        for (index, result) in replies {
            results[index] = Some(result.map_err(Error::Rejected));
        }
        shards
            .into_iter()
            .zip(results)
            .map(|(shard, result)| result.unwrap_or_else(|| Err(self.unavailable(shard))))
            .collect()
    }

    /// An account with its balance, which includes every transfer confirmed before this call.
    pub fn account(&self, id: AccountId) -> Result<Option<AccountBalance>, Error> {
        match self.ask(Question::Account(id))? {
            Answer::Account(account) => Ok(account),
            other => unreachable!("{other:?} is not about an account"),
        }
    }

    /// What an account had received and spent at a time in the past, in nanoseconds since the Unix
    /// epoch. `None` if it wasn't open yet. A time in the future gives the totals of now.
    ///
    /// This is one lookup, however long the account's history is. The answer for a time in the past
    /// never changes.
    pub fn totals_at(&self, id: AccountId, at: u64) -> Result<Option<Totals>, Error> {
        match self.ask(Question::TotalsAt(id, at))? {
            Answer::TotalsAt(totals) => Ok(totals),
            other => unreachable!("{other:?} is not about the past"),
        }
    }

    pub fn posted_transfer(&self, id: TransferId) -> Result<Option<PostedTransfer>, Error> {
        match self.ask(Question::Transfer(id))? {
            Answer::Transfer(transfer) => Ok(transfer),
            other => unreachable!("{other:?} is not about a transfer"),
        }
    }

    /// Totals for one shard as it is now. Summaries of different shards are not taken at the same
    /// instant, so they only add up while no transaction across shards is running.
    pub fn summary(&self, shard: ShardId) -> Result<ShardSummary, Error> {
        if shard.0 >= self.shard_count() {
            return Err(Reject::UnknownShard(shard).into());
        }
        match self.ask_all([shard], &Question::Summary)?.pop() {
            Some(Answer::Summary(summary)) => Ok(summary),
            other => unreachable!("{other:?} is not a summary"),
        }
    }

    /// Asks the one shard that knows the answer.
    pub(crate) fn ask(&self, question: Question) -> Result<Answer, Error> {
        let shard = question.shard(self.shard_count());
        let shard = shard.expect("only one shard has the answer");
        let mut answers = self.ask_all([shard], &question)?;
        Ok(answers.pop().expect("one answer per shard"))
    }

    /// Asks each of these shards at the same time. The answers come in any order.
    pub(crate) fn ask_all(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        question: &Question,
    ) -> Result<Vec<Answer>, Error> {
        let (channel, replies) = channel();
        let mut waiting = BTreeSet::new();
        for shard in shards {
            waiting.insert(shard);
            let (channel, asked) = (channel.clone(), question.clone());
            let run = Box::new(move |state: Result<&State, ShardId>| {
                let _ = channel.send((shard, state.map(|state| asked.answer(state))));
            });
            let scope = question.scope();
            self.actors.send(shard, Input::Read { scope, run });
        }
        drop(channel);
        let mut answers = Vec::new();
        for (shard, result) in replies {
            waiting.remove(&shard);
            let result = result.map_err(|stopped| self.unavailable(stopped))?;
            answers.push(result.map_err(|e| storage_error(&self.dir, shard, e))?);
        }
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(answers),
        }
    }

    /// The time of now for a snapshot of all shards. It is not before anything that was
    /// confirmed until now.
    pub(crate) fn snapshot(&self) -> Result<u64, Error> {
        let (channel, replies) = channel();
        let mut waiting: BTreeSet<_> = (0..self.shard_count()).map(ShardId).collect();
        for shard in &waiting {
            let (shard, channel) = (*shard, channel.clone());
            let tell = Box::new(move |clock| {
                let _ = channel.send((shard, clock));
            });
            self.actors.send(shard, Input::Clock(tell));
        }
        drop(channel);
        let mut latest = 0;
        for (shard, clock) in replies {
            waiting.remove(&shard);
            latest = latest.max(clock);
        }
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(latest),
        }
    }

    fn unavailable(&self, shard: ShardId) -> Error {
        Error::Unavailable {
            shard,
            cause: self.actors.failure(shard),
        }
    }
}

/// Checks every log in `dir` before a new ledger touches any of them.
///
/// A store is only made once there is a manifest. Logs without records are left over from a crash
/// during creation. Anything more is history whose manifest went missing.
fn refuse_existing_history(dir: &Path) -> Result<(), Error> {
    for file in fs::read_dir(dir)? {
        let file = file?;
        let name = file.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("shard-")
            && (file.file_type()?.is_dir()
                || name.ends_with(".log") && file.metadata()?.len() > FILE_HEADER_LEN as u64)
        {
            return Err(Error::Corrupt {
                path: file.path(),
                detail: "it holds records, but the ledger's manifest is missing".into(),
            });
        }
    }
    Ok(())
}

fn storage_error(dir: &Path, shard: ShardId, e: StorageError) -> Error {
    match e {
        StorageError::Io(e) => Error::Io(e),
        StorageError::Corrupt(detail) => Error::Corrupt {
            path: log_path(dir, shard),
            detail,
        },
        StorageError::CorruptStore { file, detail } => Error::Corrupt {
            path: store_path(dir, shard),
            detail: format!(
                "{file}: {detail}. Everything in this directory can be made again from the log. \
                 Move the directory away while the database is stopped, and start it again"
            ),
        },
    }
}

fn manifest_path(dir: &Path) -> PathBuf {
    dir.join("MANIFEST")
}

fn log_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}.log", shard.0))
}

/// The directory of a shard's store.
fn store_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}", shard.0))
}

fn lock(dir: &Path) -> Result<File, Error> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked(dir.into())),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}
