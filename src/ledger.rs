//! The public handle: it lays out the files, starts the shard actors and sends them requests.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::channel;

use crate::actor::{ActorSystem, ReplyTo};
use crate::log::{FILE_HEADER_LEN, Log, LogError, LogIdentity};
use crate::shard::{Request, Response, Shard, recover_all};
use crate::storage::sync_dir;
use crate::types::{
    Account, AccountBalance, AccountId, Error, PostedTransfer, Receipt, Reject, ShardId,
    ShardSummary, Transfer, TransferId,
};

/// The manifest is a log header under this shard number. It is written last, so its presence
/// means that every shard's log was created. No shard can have this number, because the count is a
/// `u16` and numbering starts at zero.
const MANIFEST_SHARD: ShardId = ShardId(u16::MAX);

/// An open ledger. Share it between threads by reference or in an `Arc`.
///
/// Every call returns after its effect is on disk. Requests that arrive together share one disk
/// sync, so throughput grows with the number of concurrent callers and with
/// [`transfer_many`](Self::transfer_many).
pub struct Ledger {
    /// Declared before the lock, so the actors stop before another process can get in.
    actors: ActorSystem,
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
        Self::start(dir, lock)
    }

    /// Opens an existing ledger. Anything that a crash interrupted is finished before this returns.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = dir.as_ref();
        if !manifest_path(dir).try_exists()? {
            return Err(Error::NotFound(dir.into()));
        }
        let lock = lock(dir)?;
        Self::start(dir, lock)
    }

    fn start(dir: &Path, lock: File) -> Result<Self, Error> {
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
            shards.push(Shard::open(file, &identity).map_err(|e| log_error(path, e))?);
        }
        recover_all(&mut shards)
            .map_err(|(i, e)| log_error(log_path(dir, ShardId(i as u16)), e))?;

        Ok(Self {
            actors: ActorSystem::start(shards)?,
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

    /// Opens an account on the shard that its id belongs to. Repeating the same call is harmless.
    pub fn open_account(&self, account: Account) -> Result<(), Error> {
        match self.call(self.shard_of(account.id), Request::OpenAccount(account))? {
            Response::AccountOpened(result) => Ok(result?),
            other => unreachable!("{other:?}"),
        }
    }

    /// Posts a transfer, or finds that it was already posted.
    ///
    /// When this returns `Ok`, the transfer is final. If the accounts are on different shards, the
    /// credit can stay in `credits_pending` for a moment before it shows in `credits_posted`.
    pub fn transfer(&self, transfer: Transfer) -> Result<Receipt, Error> {
        self.transfer_many(&[transfer]).pop().unwrap()
    }

    /// Posts independent transfers together, which is much faster than one at a time. Results are
    /// in the order of `transfers`, and one that fails does not stop the others.
    pub fn transfer_many(&self, transfers: &[Transfer]) -> Vec<Result<Receipt, Error>> {
        let (channel, replies) = channel();
        let mut results: Vec<Option<Result<Receipt, Error>>> =
            transfers.iter().map(|_| None).collect();
        for (index, transfer) in transfers.iter().enumerate() {
            let reply_to = ReplyTo {
                index,
                channel: channel.clone(),
            };
            self.actors.request(
                self.shard_of(transfer.debit),
                reply_to,
                Request::Transfer(*transfer),
            );
        }
        drop(channel);
        // Ends when every shard has replied or dropped its copy of the channel.
        for (index, response) in replies {
            results[index] = Some(match response {
                Response::Transferred(result) => result.map_err(Error::Rejected),
                other => unreachable!("{other:?}"),
            });
        }
        transfers
            .iter()
            .zip(results)
            .map(|(t, result)| {
                result.unwrap_or_else(|| Err(self.unavailable(self.shard_of(t.debit))))
            })
            .collect()
    }

    pub fn account(&self, id: AccountId) -> Result<Option<AccountBalance>, Error> {
        match self.call(self.shard_of(id), Request::GetAccount(id))? {
            Response::Account(account) => Ok(account),
            other => unreachable!("{other:?}"),
        }
    }

    /// Looks up a transfer on the shard of either of its accounts.
    pub fn posted_transfer(
        &self,
        shard: ShardId,
        id: TransferId,
    ) -> Result<Option<PostedTransfer>, Error> {
        match self.call(shard, Request::GetTransfer(id))? {
            Response::Transfer(transfer) => Ok(transfer),
            other => unreachable!("{other:?}"),
        }
    }

    /// Totals for one shard. Summaries of different shards are not taken at the same instant, so
    /// they only add up while no cross-shard transfer is running.
    pub fn summary(&self, shard: ShardId) -> Result<ShardSummary, Error> {
        match self.call(shard, Request::Summary)? {
            Response::Summary(summary) => Ok(summary),
            other => unreachable!("{other:?}"),
        }
    }

    fn call(&self, shard: ShardId, request: Request) -> Result<Response, Error> {
        if shard.0 >= self.shard_count() {
            return Err(Reject::UnknownShard(shard).into());
        }
        let (channel, replies) = channel();
        self.actors
            .request(shard, ReplyTo { index: 0, channel }, request);
        match replies.recv() {
            Ok((_, response)) => Ok(response),
            Err(_) => Err(self.unavailable(shard)),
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
/// Logs without records are left over from a crash during creation. Anything more is history whose
/// manifest went missing.
fn refuse_existing_history(dir: &Path) -> Result<(), Error> {
    for file in fs::read_dir(dir)? {
        let file = file?;
        let name = file.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("shard-")
            && name.ends_with(".log")
            && file.metadata()?.len() > FILE_HEADER_LEN as u64
        {
            return Err(Error::Corrupt {
                path: file.path(),
                detail: "it holds records, but the ledger's manifest is missing".into(),
            });
        }
    }
    Ok(())
}

fn log_error(path: PathBuf, e: LogError) -> Error {
    match e {
        LogError::Io(e) => Error::Io(e),
        LogError::Corrupt(detail) => Error::Corrupt { path, detail },
    }
}

fn manifest_path(dir: &Path) -> PathBuf {
    dir.join("MANIFEST")
}

fn log_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}.log", shard.0))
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
