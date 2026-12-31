//! Backups: taking one while the database runs, and making a new database from it.
//!
//! A backup is a copy of all logs, because they are the truth and everything else can be made from
//! them. What takes some care is that the copies fit together, although the shards never stop.
//!
//! 1. All shards are asked for their clocks. The highest one is the time of the backup, so everything
//!    that was confirmed before is in it.
//! 2. Everything that a shard has held since before that time has to end, so that the logs say how.
//! 3. Each shard promises to write nothing up to that time any more, and says where its log ends. See
//!    [`Input::End`](crate::shard::Input::End).
//! 4. The logs are copied up to there, while new records are added behind it.
//!
//! The copies also have some records from after that time. Restoring leaves them out. What is left on
//! the shards fits together, for any time up to that of the backup, and `src/shard.rs` explains why. So
//! a database can also be restored to an earlier time, for example before a wrong `DELETE`.
//!
//! Logs only ever grow. So a second backup in the same folder copies only what is new. The file
//! `BACKUP` says how much of each copy counts, and is replaced last. If something goes wrong before
//! that, the folder still has the backup from before.
//!
//! The new database gets an id of its own, which is in every frame of its logs. So none of its files can
//! be mistaken for those of the old one, and its nodes never talk to the old ones.
//!
//! `docs/backup-format.md` describes the files.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::cluster::moving::read_log_anywhere;
use crate::cluster::node_file::{LogEnd, NodeFile};
use crate::cluster::{Cluster, RestorePoint};
use crate::ledger::{
    self, Ledger, MANIFEST_SHARD, log_path, memory_per_shard, open_shard, storage_error,
};
use crate::log::{
    Chain, FILE_HEADER_LEN, Ignore, Log, LogIdentity, LogPosition, Replay, USUAL_PAYLOAD,
};
use crate::numbers::{AttemptNumber, Lsn, ShardCount, Time};
use crate::record::{Attempt, Cut, Entry, LoggedWrite, Record, take};
use crate::sql::value::{Type, Value};
use crate::storage::{StorageError, sync_dir};
use crate::types::{Error, ShardId};

/// The file that makes a folder a backup.
const NAME: &str = "BACKUP";
const NEW_NAME: &str = "BACKUP.tmp";
const LOCK: &str = "LOCK";
const MAGIC: [u8; 8] = *b"PONEGBAK";
const VERSION: u32 = 1;

/// How long to wait for a shard that is away, for example because it is moving to another node, or that
/// doesn't answer.
const PATIENCE: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 10 });
const RETRY: Duration = Duration::from_millis(50);

/// How much of a file is read at once.
const CHUNK: usize = 4 << 20;

fn fail(message: impl Into<String>) -> Error {
    Error::Backup(message.into())
}

/// What a backup has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackupReceipt {
    /// Everything up to this time is in the backup, in nanoseconds since the Unix epoch. That includes
    /// all that was confirmed before the backup began.
    pub as_of: u64,
    /// The size of all its files.
    pub bytes: u64,
    /// How much of that is new, compared with the backup that was in the folder before.
    pub new_bytes: u64,
}

/// The file `BACKUP`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Contents {
    database: u128,
    as_of: Time,
    /// The end of each shard's log that counts. What follows is left over from an attempt that failed.
    ends: Vec<LogPosition>,
    /// The posting times of the tables.
    tables: Vec<Time>,
}

impl Contents {
    fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.database.to_le_bytes());
        out.extend(self.as_of.to_le_bytes());
        out.extend((self.ends.len() as u16).to_le_bytes());
        for end in &self.ends {
            out.extend(end.offset.to_le_bytes());
            out.extend(end.last_frame.to_le_bytes());
            out.extend(end.next_lsn.to_le_bytes());
            out.extend(end.last_crc.to_le_bytes());
            out.extend(end.last_at.to_le_bytes());
        }
        out.extend((self.tables.len() as u32).to_le_bytes());
        for posted_at in &self.tables {
            out.extend(posted_at.to_le_bytes());
        }
        out.extend(crc32fast::hash(&out).to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, &'static str> {
        let damaged = "the file is damaged";
        let (bytes, crc) = bytes.split_last_chunk().ok_or(damaged)?;
        if crc32fast::hash(bytes) != u32::from_le_bytes(*crc) {
            return Err(damaged);
        }
        let mut input = bytes;
        let magic: [u8; 8] = take(&mut input).ok_or(damaged)?;
        let version = take(&mut input).ok_or(damaged)?;
        if magic != MAGIC || u32::from_le_bytes(version) != VERSION {
            return Err("its format is not supported");
        }
        let contents = Self::decode_content(&mut input);
        contents.filter(|_| input.is_empty()).ok_or(damaged)
    }

    fn decode_content(input: &mut &[u8]) -> Option<Self> {
        let number = |input: &mut &[u8]| take(input).map(u64::from_le_bytes);
        let time = |input: &mut &[u8]| take(input).map(Time::from_le_bytes);
        let database = u128::from_le_bytes(take(input)?);
        let as_of = time(input)?;
        let ends = (0..u16::from_le_bytes(take(input)?)).map(|_| {
            Some(LogPosition {
                offset: number(input)?,
                last_frame: number(input)?,
                next_lsn: Lsn::new(number(input)?),
                last_crc: u32::from_le_bytes(take(input)?),
                last_at: time(input)?,
            })
        });
        let ends = ends.collect::<Option<Vec<_>>>()?;
        if ends.is_empty() {
            return None;
        }
        let tables = (0..u32::from_le_bytes(take(input)?)).map(|_| time(input));
        let tables = tables.collect::<Option<_>>()?;
        Some(Self {
            database,
            as_of,
            ends,
            tables,
        })
    }

    fn read(dir: &Path) -> Result<Option<Self>, Error> {
        let path = dir.join(NAME);
        match fs::read(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            bytes => match Self::decode(&bytes?) {
                Ok(contents) => Ok(Some(contents)),
                Err(detail) => Err(Error::Corrupt {
                    path,
                    detail: detail.into(),
                }),
            },
        }
    }

    /// Replaces the file. After a crash, the old one or the new one is there.
    fn write(&self, dir: &Path) -> io::Result<()> {
        let new = dir.join(NEW_NAME);
        let mut file = create_private(&new)?;
        file.write_all(&self.encode())?;
        file.sync_all()?;
        fs::rename(&new, dir.join(NAME))?;
        sync_dir(dir)
    }

    fn shard_count(&self) -> ShardCount {
        ShardCount::new(self.ends.len() as u16).expect("it has shard 0")
    }

    /// The identity of a shard's log.
    fn identity(&self, shard: ShardId) -> LogIdentity {
        LogIdentity {
            database: self.database,
            shard,
            shard_count: self.shard_count(),
        }
    }
}

/// The copy of a shard's log. It has another name than the original, so that the folder can't be taken
/// for a database.
fn copy_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}.backup", shard.0))
}

/// Makes a new file that only its owner can read, in place of what may be there. That isn't written to,
/// because it can be readable for others, or a link to something else.
fn create_private(path: &Path) -> io::Result<File> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Opens a file that [`create_private`] has made. Somebody may have replaced it or let others read it
/// since.
fn open_private(path: &Path) -> io::Result<File> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::other("it is not a regular file"));
    }
    let file = OpenOptions::new().write(true).open(path)?;
    #[cfg(unix)]
    file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    Ok(file)
}

/// Makes the folder if it isn't there, but not the one that it is in. If that is missing, a disk may not
/// be mounted.
fn make_folder(dir: &Path) -> Result<(), Error> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    match builder.create(dir) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && dir.is_dir() => return Ok(()),
        Err(e) => return Err(fail(format!("can't make {}: {e}", dir.display()))),
        Ok(()) => {}
    }
    if let Some(parent) = fs::canonicalize(dir)?.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Fails if a folder without a backup has files that no attempt to make one can have left.
fn refuse_other_files(dir: &Path) -> Result<(), Error> {
    for file in fs::read_dir(dir)? {
        let name = file?.file_name();
        let name = name.to_string_lossy();
        let is_copy = name.starts_with("shard-") && name.ends_with(".backup");
        if !is_copy && ![LOCK, NEW_NAME].contains(&&*name) {
            return Err(fail(format!(
                "{} has other files, such as {name}. A backup needs a folder of its own",
                dir.display()
            )));
        }
    }
    Ok(())
}

/// Tries again for a while if a shard is away. Each attempt gets the time when it has to end.
fn with_patience<T>(mut attempt: impl FnMut(Instant) -> Result<T, Error>) -> Result<T, Error> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match attempt(deadline) {
            Err(Error::Unavailable { .. }) if Instant::now() < deadline => {
                std::thread::sleep(RETRY);
            }
            result => return result,
        }
    }
}

impl Ledger {
    /// Makes a backup of the whole database in the folder `dir` on this machine, while the database is in
    /// use. In a cluster, this also gets the shards of the other nodes.
    ///
    /// If the folder has an older backup of the same database, that is brought up to date, and only what is
    /// new has to be copied. If this fails, the older one is still good.
    ///
    /// [`Backup`] makes a new database from it.
    pub fn back_up(&self, dir: impl AsRef<Path>) -> Result<BackupReceipt, Error> {
        let dir = dir.as_ref();
        let parent = dir.parent().filter(|p| !p.as_os_str().is_empty());
        let place = fs::canonicalize(dir);
        // If neither is there, `make_folder` says so.
        let place = place.or_else(|_| fs::canonicalize(parent.unwrap_or(Path::new("."))));
        let own = fs::canonicalize(&self.dir)?;
        if place.is_ok_and(|place| place.starts_with(own)) {
            return Err(fail(
                "the backup can't be in the directory of the database, because it would be lost with it",
            ));
        }
        make_folder(dir)?;
        let old = Contents::read(dir)?;
        if old.is_none() {
            refuse_other_files(dir)?;
        }
        let _lock = ledger::lock(dir).map_err(|e| match e {
            Error::Locked(dir) => {
                fail(format!("another backup is being made in {}", dir.display()))
            }
            e => e,
        })?;
        // It may have changed before the lock was there.
        let old = Contents::read(dir)?.or(old);
        let shard_count = self.shard_count();
        if let Some(old) = &old
            && (old.database, old.ends.len())
                != (self.identity.database, usize::from(shard_count.get()))
        {
            return Err(fail(format!(
                "{} has a backup of another database",
                dir.display()
            )));
        }

        let shards = || shard_count.shards();
        let as_of = with_patience(|deadline| self.snapshot_before(deadline))?;
        if old.as_ref().is_some_and(|old| old.as_of > as_of) {
            return Err(is_older(dir));
        }
        // Otherwise a coordinator could call something off after the end of its copy, although all shards hold their parts in
        // theirs. The new database would make that, and its client has heard that it has failed.
        with_patience(|deadline| self.wait_for_holds_before(as_of, deadline))?;
        let ends = with_patience(|deadline| self.ends(shards(), as_of, deadline))?;
        // Shard 0 has made all of them that count, or knows that it has to.
        let tables = with_patience(|deadline| self.tables(None, Some(deadline)))?;
        let tables = tables.iter().map(|t| t.posted_at);
        let mut contents = Contents {
            database: self.identity.database,
            as_of,
            ends: Vec::new(),
            tables: tables.filter(|at| *at <= as_of).collect(),
        };
        let mut new_bytes = 0;
        for (shard, end) in ends {
            let start = old.as_ref().map(|old| old.ends[usize::from(shard.0)]);
            let end = self.copy_log(shard, start, end, dir)?;
            new_bytes += end.offset - start.map_or(0, |start| start.offset);
            contents.ends.push(end);
        }
        sync_dir(dir)?;
        contents.write(dir)?;
        Ok(BackupReceipt {
            as_of: as_of.get(),
            bytes: contents.ends.iter().map(|end| end.offset).sum(),
            new_bytes,
        })
    }

    /// Adds what is missing to the copy of a log, from `start` up to `end`. Checks each frame, so a backup
    /// also finds out whether the old parts of the logs can still be read.
    fn copy_log(
        &self,
        shard: ShardId,
        start: Option<LogPosition>,
        end: LogEnd,
        dir: &Path,
    ) -> Result<LogPosition, Error> {
        let path = copy_path(dir, shard);
        let identity = LogIdentity {
            shard,
            ..self.identity
        };
        let mut file = match start {
            None => {
                let mut file = create_private(&path)?;
                file.write_all(&identity.encode())?;
                file
            }
            Some(start) => {
                if end.len < start.offset {
                    return Err(is_older(dir));
                }
                let missing = |detail: String| Error::Corrupt {
                    path: path.clone(),
                    detail,
                };
                let mut file = open_private(&path).map_err(|e| missing(e.to_string()))?;
                if file.metadata()?.len() < start.offset {
                    return Err(missing("the end is missing".into()));
                }
                // An earlier attempt may have left something behind it.
                file.set_len(start.offset)?;
                file.seek(SeekFrom::End(0))?;
                file
            }
        };

        let mut chain = Chain::new(&identity, start);
        let mut unchecked = Vec::new();
        let mut last_progress = Instant::now();
        while chain.position().offset < end.len {
            let have = chain.position().offset + unchecked.len() as u64;
            if have >= end.len {
                // Also if this is another log, where `start` is in the middle of a frame.
                let e = StorageError::Corrupt("the log doesn't end where it should".into());
                return Err(not_its_continuation(shard, start.is_some(), e));
            }
            let deadline = last_progress + PATIENCE;
            let read = read_log_anywhere(self.places(), &self.dir, shard, have, deadline);
            let mut bytes = match read {
                Ok(bytes) if !bytes.is_empty() => bytes,
                _ if Instant::now() < deadline => {
                    std::thread::sleep(RETRY);
                    continue;
                }
                Ok(_) => return Err(is_older(dir)),
                Err(e) => return Err(fail(format!("can't copy shard {}: {e}", shard.0))),
            };
            last_progress = Instant::now();
            // What follows may not be synced yet.
            bytes.truncate(usize::try_from(end.len - have).unwrap_or(usize::MAX));
            unchecked.append(&mut bytes);
            let mut checked = 0;
            loop {
                let frame = chain.read(&unchecked[checked..], &mut Ignore);
                match frame.map_err(|e| not_its_continuation(shard, start.is_some(), e))? {
                    Some(len) => checked += len,
                    None => break,
                }
            }
            file.write_all(&unchecked[..checked])?;
            unchecked.drain(..checked);
        }
        if LogEnd::from(chain.position()) != end {
            let e = StorageError::Corrupt("the last frame is another one".into());
            return Err(not_its_continuation(shard, start.is_some(), e));
        }
        file.sync_all()?;
        Ok(chain.position())
    }
}

/// The database has lost something that the backup has.
fn is_older(dir: &Path) -> Error {
    fail(format!(
        "the backup in {} is newer than the database. Keep it, and use another folder",
        dir.display()
    ))
}

fn not_its_continuation(shard: ShardId, is_update: bool, e: StorageError) -> Error {
    let hint = match is_update {
        true => {
            ". If the files of the database were replaced since the last backup, use another folder"
        }
        false => "",
    };
    fail(format!("can't copy shard {}: {e}{hint}", shard.0))
}

/// A backup that [`Database::back_up`](crate::Database::back_up) has made. It can become a new
/// database, on one machine or as a cluster, with the same number of shards.
///
/// The new database has everything up to [`Backup::as_of`], or up to an earlier time that was chosen with
/// [`Backup::until`]. A transaction is in it as a whole or not at all.
#[derive(Clone, Debug)]
pub struct Backup {
    dir: PathBuf,
    contents: Contents,
    until: Time,
}

impl Backup {
    /// Opens the backup in a folder. Its files are only checked when they are used.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = dir.as_ref();
        let contents = Contents::read(dir)?;
        let contents = contents
            .ok_or_else(|| fail(format!("there is no complete backup in {}", dir.display())))?;
        Ok(Self {
            dir: dir.into(),
            until: contents.as_of,
            contents,
        })
    }

    /// The last time that the new ledger will have, in nanoseconds since the Unix epoch.
    pub fn as_of(&self) -> u64 {
        self.until.get()
    }

    /// [`Self::as_of`] as text, such as `2026-12-28 13:28:42.123456+00`.
    pub fn as_of_text(&self) -> String {
        Value::from_time(self.until).to_string()
    }

    pub fn shard_count(&self) -> u16 {
        self.contents.shard_count().get()
    }

    /// Leaves out everything after this time, in nanoseconds since the Unix epoch.
    pub fn until(self, time: u64) -> Result<Self, Error> {
        self.until_time(Time::new(time))
    }

    fn until_time(mut self, time: Time) -> Result<Self, Error> {
        if time > self.contents.as_of {
            self.until = self.contents.as_of;
            return Err(fail(format!(
                "the backup only has what happened up to {}",
                self.as_of_text()
            )));
        }
        self.until = time;
        Ok(self)
    }

    /// Like [`Self::until`], with a time such as `2026-12-28 13:28:42+00`. Without the `+00`, it is in
    /// UTC too. The whole microsecond counts, because that is how exact times in SQL are.
    pub fn until_text(self, time: &str) -> Result<Self, Error> {
        let parsed = Value::parse(time, Type::Timestamptz).map_err(|e| fail(e.message))?;
        let Value::Timestamptz(micros) = parsed else {
            return Err(fail(format!("{time} is not a time")));
        };
        let last = i128::from(micros) * 1_000 + 999;
        // Times that nanoseconds can't express are before or after everything here.
        let last = Time::new(last.clamp(0, u64::MAX.into()) as u64);
        // The backup ends in the middle of a microsecond.
        let as_of = self.contents.as_of;
        let is_the_end = Value::from_time(last) == Value::from_time(as_of);
        self.until_time(if is_the_end { as_of } else { last })
    }

    /// Makes a new database in `dir`, which [`Database::open`](crate::Database::open)
    /// can open then. After an error, don't use what is in `dir`.
    pub fn restore(&self, dir: impl AsRef<Path>) -> Result<(), Error> {
        let dir = dir.as_ref();
        let mut database = [0; 16];
        getrandom::fill(&mut database).map_err(io::Error::other)?;
        self.make_files(dir, u128::from_le_bytes(database), None)?;
        // This finishes the transactions that were on their way.
        Ledger::open(dir)?;
        Ok(())
    }

    /// Makes a cluster file for a new database with what is in this backup. See [`Cluster::generate`].
    /// Each node has to be made with [`Self::restore_node`].
    pub fn generate_cluster(&self, addresses: &[String]) -> Result<String, Error> {
        self.generate_cluster_with_copies(addresses, 1)
    }

    /// Like [`Self::generate_cluster`], but with several copies of each shard. See
    /// [`Cluster::generate_with_copies`].
    pub fn generate_cluster_with_copies(
        &self,
        addresses: &[String],
        copies: u16,
    ) -> Result<String, Error> {
        let point = RestorePoint {
            database: self.contents.database,
            until: self.until,
        };
        Cluster::generate_with(addresses, self.shard_count(), copies, Some(point))
    }

    /// Makes one node of a cluster in `dir`, which
    /// [`Database::open_node`](crate::Database::open_node) can open then. It gets the shards that the
    /// cluster file has for it.
    ///
    /// The cluster file must come from [`Self::generate_cluster`], and says up to what time this goes. So
    /// all nodes get the same, even if somebody has brought the backup up to date in between. Returns
    /// that time, like [`Self::as_of_text`].
    pub fn restore_node(
        &self,
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
    ) -> Result<String, Error> {
        let point = cluster.restored.ok_or_else(|| {
            fail("the cluster file is for an empty database. Make one from the backup")
        })?;
        let same_shards = cluster.shard_count == self.contents.shard_count();
        if point.database != self.contents.database || !same_shards {
            return Err(fail("the cluster file was made from another backup"));
        }
        let backup = self.clone().until_time(point.until)?;
        let file = NodeFile::new(node, cluster.first_shards(node)?)?;
        backup.make_files(dir.as_ref(), cluster.database, Some(file))?;
        Ok(backup.as_of_text())
    }

    fn make_files(&self, dir: &Path, database: u128, node: Option<NodeFile>) -> Result<(), Error> {
        let identity = LogIdentity {
            database,
            shard: MANIFEST_SHARD,
            shard_count: self.contents.shard_count(),
        };
        let mut restored = Vec::new();
        let lock = Ledger::make_files(dir, &identity, node, |dir, identity, shards| {
            // Under other names until all are complete. Otherwise the next attempt would take them for a
            // ledger that has lost its manifest.
            let new_path = |shard| log_path(dir, shard).with_extension("restoring");
            for_each(shards, |shard| {
                self.restore_log(&LogIdentity { shard, ..*identity }, &new_path(shard))
            })?;
            for shard in shards {
                fs::rename(new_path(*shard), log_path(dir, *shard))?;
            }
            restored = shards.to_vec();
            Ok(())
        })?;
        // Opening a shard checks its records, and makes its store.
        let memory = memory_per_shard(restored.len());
        for_each(&restored, |shard| {
            open_shard(dir, &identity, shard, memory).map(drop)
        })?;
        drop(lock);
        Ok(())
    }

    /// Writes the log of a shard anew, for another database, without what is too late.
    fn restore_log(&self, new: &LogIdentity, to: &Path) -> Result<(), Error> {
        let shard = new.shard;
        let path = copy_path(&self.dir, shard);
        let corrupt = |detail: String| Error::Corrupt {
            path: path.clone(),
            detail,
        };
        let in_copy = |e: StorageError| match e {
            StorageError::Corrupt(detail) => corrupt(detail),
            e => storage_error(&self.dir, shard, e),
        };
        let end = self.contents.ends[usize::from(shard.0)];
        let mut copy = File::open(&path).map_err(|e| corrupt(e.to_string()))?;
        let mut header = [0; FILE_HEADER_LEN];
        copy.read_exact(&mut header)
            .map_err(|_| corrupt("the file header is missing".into()))?;
        let identity = LogIdentity::decode(&header).map_err(corrupt)?;
        if identity != self.contents.identity(shard) {
            return Err(corrupt("it is not the copy of this shard".into()));
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(to)?;
        Log::create(&mut file, new)?;
        let mut log = Log::open(file, new, None, &mut Ignore)
            .map_err(|e| storage_error(&self.dir, shard, e))?;

        let tables = self.contents.tables.iter();
        let mut kept = Kept {
            shard,
            cut: Cut::new(self.until),
            tables: tables.filter(|at| **at <= self.until).count(),
            held: HashMap::new(),
            entries: Vec::new(),
            bytes: 0,
        };
        let mut chain = Chain::new(&identity, None);
        let mut copy = copy.take(end.offset - FILE_HEADER_LEN as u64);
        let mut unchecked = Vec::new();
        while !kept.cut.is_done() && chain.position().offset < end.offset {
            let mut chunk = copy.by_ref().take(CHUNK as u64);
            if chunk.read_to_end(&mut unchecked)? == 0 {
                return Err(corrupt("the end is missing".into()));
            }
            let mut checked = 0;
            while !kept.cut.is_done()
                && let Some(len) = chain
                    .read(&unchecked[checked..], &mut kept)
                    .map_err(in_copy)?
            {
                checked += len;
                // Few large frames instead of many small ones, because each needs a sync.
                if kept.bytes >= USUAL_PAYLOAD {
                    log.append(&kept.entries)?;
                    kept.entries.clear();
                    kept.bytes = 0;
                }
            }
            unchecked.drain(..checked);
        }
        if !kept.cut.is_done() && chain.position() != end {
            return Err(corrupt("it doesn't end where it should".into()));
        }
        log.append(&kept.entries)?;
        Ok(())
    }
}

/// Collects the records up to a time.
struct Kept {
    shard: ShardId,
    cut: Cut,
    /// How many tables there were at that time.
    tables: usize,
    /// The holds about other tables, with their records. That is fine as long as they aren't made: a transaction can make a
    /// table and rows, and then be called off.
    held: HashMap<Attempt, Lsn>,
    entries: Vec<Entry>,
    /// About how long they are in a log.
    bytes: usize,
}

impl Replay for Kept {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        if !self.cut.keeps(entry) {
            return Ok(());
        }
        // Programs from before there were backups could give a row an earlier time than its table, if
        // the clocks of two shards differed. The next table would get the same number.
        let mut unknown = None;
        for write in entry.record.writes() {
            self.bytes += write.encoded_len();
            let table = match write {
                LoggedWrite::InsertRow { key, .. } | LoggedWrite::ChangeRow { key, .. } => {
                    Some(key.table)
                }
                LoggedWrite::BuildIndex { index, .. } => Some(*index),
                _ => None,
            };
            if table.is_some_and(|table| table.get() as usize >= self.tables) {
                unknown = Some(lsn);
            }
        }
        let own = |number| Attempt {
            coordinator: self.shard,
            number,
        };
        let made = match entry.record {
            Record::Held { attempt, .. } | Record::Staged { attempt, .. } => {
                self.held.extend(unknown.map(|lsn| (attempt, lsn)));
                None
            }
            Record::Prepared { .. } => {
                let attempt = own(AttemptNumber::of_record(lsn));
                self.held.extend(unknown.map(|lsn| (attempt, lsn)));
                None
            }
            Record::Posted { attempt, .. } => self.held.remove(&attempt),
            Record::Committed { hold } => self.held.remove(&own(hold)),
            Record::Released { attempt } => {
                self.held.remove(&attempt);
                None
            }
            Record::Aborted { hold } => {
                self.held.remove(&own(hold));
                None
            }
            _ => unknown,
        };
        if let Some(lsn) = made {
            return Err(StorageError::Corrupt(format!(
                "record {lsn} is about a table that didn't exist at that time. Restore to a time \
                 a little later or earlier"
            )));
        }
        self.bytes += 64;
        let mut entry = entry.clone();
        if let Record::Copies(_) = entry.record {
            // The new database has its own nodes. This keeps the time and says nothing about them.
            entry.record = Record::Leader;
        }
        self.entries.push(entry);
        Ok(())
    }
}

/// Works on several shards at the same time. Begins no more after one has failed.
fn for_each(
    shards: &[ShardId],
    work: impl Fn(ShardId) -> Result<(), Error> + Sync,
) -> Result<(), Error> {
    let next = AtomicUsize::new(0);
    let run = || {
        while let Some(shard) = shards.get(next.fetch_add(1, Ordering::SeqCst)) {
            work(*shard).inspect_err(|_| next.store(shards.len(), Ordering::SeqCst))?;
        }
        Ok(())
    };
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        let threads = (0..cpus.min(shards.len())).map(|_| scope.spawn(run));
        let threads: Vec<_> = threads.collect();
        let results = threads.into_iter().map(|t| t.join().expect("it panicked"));
        results.collect::<Vec<_>>().into_iter().collect()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::Database;
    use crate::sql::session::Session;

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    #[test]
    fn a_shard_that_does_not_answer_ends_the_backup() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::create(dir.path().join("db"), 2).unwrap();
        let folder = dir.path().join("backup");
        let (go_on, wait) = std::sync::mpsc::channel::<()>();
        let wait = std::sync::Mutex::new(wait);
        // The shard runs this itself, so it can't do anything else.
        ledger.places().clock(ShardId(1), move |_| {
            let _ = wait.into_inner().unwrap().recv();
        });
        let deadline = Instant::now() + Duration::from_millis(50);
        for result in [
            ledger.snapshot_before(deadline).map(drop),
            ledger.ends([ShardId(1)], Time::new(1), deadline).map(drop),
            ledger.back_up(&folder).map(drop),
        ] {
            let error = result.unwrap_err();
            assert!(
                matches!(error, Error::Unavailable { shard, .. } if shard == ShardId(1)),
                "{error}"
            );
        }
        drop(go_on);
        ledger.back_up(&folder).unwrap();
    }

    #[test]
    fn a_damaged_file_is_noticed() {
        let end = LogPosition {
            offset: 1 << 40,
            last_frame: 1 << 39,
            next_lsn: Lsn::new(77),
            last_crc: 5,
            last_at: Time::new(1 << 60),
        };
        let contents = Contents {
            database: 1 << 100,
            as_of: Time::new(1 << 61),
            ends: vec![end; 3],
            tables: vec![Time::new(1), Time::new(2)],
        };
        let good = contents.encode();
        assert_eq!(Contents::decode(&good), Ok(contents));
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 1;
            assert!(Contents::decode(&bad).is_err());
            assert!(Contents::decode(&good[..i]).is_err());
        }
        let without_shards = Contents {
            ends: Vec::new(),
            ..Contents::decode(&good).unwrap()
        };
        assert!(Contents::decode(&without_shards.encode()).is_err());
    }

    /// Even if the shard with the list of tables has a clock that is far ahead, and then another shard
    /// has. A backup that ends in between would have rows without a table.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_is_later_than_its_table_and_what_its_client_has_seen() {
        const HOUR: u64 = 3_600 * 1_000_000_000;
        let dir = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
        let ledger = &database.ledger;
        let start = ledger.snapshot().unwrap();
        ledger.ends([ShardId(0)], start + HOUR, soon()).unwrap();

        let mut session = Session::new(database.clone());
        let mut run = async |sql: &str| {
            let (_, error) = session.run_script(sql).await;
            assert_eq!(error, None);
        };
        run("CREATE TABLE notes (id int PRIMARY KEY)").await;
        run("INSERT INTO notes VALUES (1), (2), (3), (4), (5), (6), (7), (8)").await;
        let folder = dir.path().join("backup");
        ledger.back_up(&folder).unwrap();
        let backup = Backup::open(&folder).unwrap();
        let [table] = backup.contents.tables[..] else {
            panic!("there is one table");
        };
        assert!(table > start + HOUR);
        // This fails if there is a row.
        let before = backup.clone().until((table - 1).get()).unwrap();
        before.restore(dir.path().join("before")).unwrap();

        // Each statement is on some shard, and must be later than all before.
        ledger.ends([ShardId(3)], start + 2 * HOUR, soon()).unwrap();
        let insert = async |shard| {
            let row = crate::sim::insert(shard, 1, 0);
            let receipt = ledger.commit(crate::sim::all_of([row]), true).await;
            receipt.unwrap().posted_at
        };
        let on_3 = insert(3).await;
        let on_1 = insert(1).await;
        assert!(on_3 > start + 2 * HOUR && on_1 > on_3);
    }

    /// Its log has the rows of a table that never came to be.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_that_was_called_off_does_not_spoil_a_backup() {
        let dir = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
        let [mut one, mut other] = [(); 2].map(|()| Session::new(database.clone()));
        let (_, error) = one
            .run_script("CREATE TABLE notes (id int PRIMARY KEY)")
            .await;
        assert_eq!(error, None);
        // Whichever shard coordinates, another one refuses some of these.
        for taken in 1..=8 {
            let rows = "VALUES (1), (2), (3), (4), (5), (6), (7), (8)";
            let begin = format!(
                "BEGIN; CREATE TABLE lost (id int PRIMARY KEY); INSERT INTO lost {rows};
                 INSERT INTO notes {rows}"
            );
            assert_eq!(one.run_script(&begin).await.1, None);
            let insert = format!("INSERT INTO notes VALUES ({taken})");
            assert_eq!(other.run_script(&insert).await.1, None);
            assert!(one.run_script("COMMIT").await.1.is_some());
            assert_eq!(other.run_script("DELETE FROM notes").await.1, None);
        }

        let folder = dir.path().join("backup");
        database.ledger.back_up(&folder).unwrap();
        let backup = Backup::open(&folder).unwrap();
        assert_eq!(backup.contents.tables.len(), 1);
        backup.restore(dir.path().join("new")).unwrap();
        let restored = Arc::new(Database::open(dir.path().join("new")).unwrap());
        let mut session = Session::new(restored);
        // The next table gets the number of the one that was lost.
        let sql = "CREATE TABLE next (id int PRIMARY KEY); INSERT INTO next VALUES (1)";
        assert_eq!(session.run_script(sql).await.1, None);
    }

    /// Databases from before [`Database::back_up`](crate::Database::back_up) was there can have such rows.
    #[test]
    fn rows_without_a_table_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::create(dir.path().join("db"), 1).unwrap();
        ledger.insert(0, 1).unwrap();
        let folder = dir.path().join("backup");
        ledger.back_up(&folder).unwrap();
        let error = Backup::open(&folder)
            .unwrap()
            .restore(dir.path().join("new"))
            .unwrap_err();
        assert!(error.to_string().contains("didn't exist"), "{error}");
    }
}
