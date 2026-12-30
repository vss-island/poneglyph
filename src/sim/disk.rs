//! A disk and a directory in memory. A crash can lose or damage whatever was not synced, and any operation
//! can be made to fail.

use super::*;

pub(super) type Fuse = Option<Arc<Countdown>>;

/// What fails when a [`Countdown`] ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    /// Everything, because the machine stops.
    Crash,
    /// One read
    Read,
    /// One change of a file or of the directory, or one sync
    Write,
    /// All new data, but syncs still work.
    FullDisk,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Read,
    Write,
    Truncate,
    Sync,
}

pub(super) struct Countdown {
    fault: Fault,
    /// How many operations are left until the first one that fails. Only those count that can fail.
    left: AtomicU64,
}

impl Countdown {
    pub(super) fn new(fault: Fault, operations: u64) -> Fuse {
        let left = AtomicU64::new(operations);
        Some(Arc::new(Self { fault, left }))
    }

    pub(super) fn has_ended(&self) -> bool {
        self.left.load(Ordering::Relaxed) == 0
    }
}

/// Counts one operation, and fails if its time has come.
fn burn(fuse: &Fuse, operation: Operation) -> io::Result<()> {
    let Some(fuse) = fuse else {
        return Ok(());
    };
    let counts = match fuse.fault {
        Fault::Crash | Fault::Write => operation != Operation::Read,
        Fault::Read => operation == Operation::Read,
        Fault::FullDisk => operation == Operation::Write,
    };
    let left = fuse.left.load(Ordering::Relaxed);
    let only_once = matches!(fuse.fault, Fault::Read | Fault::Write);
    if !counts || left == 0 && only_once {
        return Ok(());
    }
    fuse.left.store(left.saturating_sub(1), Ordering::Relaxed);
    if left > 1 {
        return Ok(());
    }
    Err(match fuse.fault {
        Fault::FullDisk => io::ErrorKind::StorageFull.into(),
        fault => io::Error::other(format!("{fault:?}")),
    })
}

#[derive(Default)]
struct Disk {
    bytes: Vec<u8>,
    synced: usize,
    /// What a failed sync did not write. The operating system forgets that these bytes are not on
    /// disk, so later syncs succeed without them. Reads still find them, until the power is lost.
    /// As on ext4, writing them again doesn't help. Only cutting them off does.
    forgotten: Range<usize>,
    /// What was in places that were written again since the last sync, newest last.
    replaced: Vec<(usize, Vec<u8>)>,
    /// Shared by every disk of a machine.
    fuse: Fuse,
}

impl Disk {
    fn cut(&mut self, len: usize) {
        self.bytes.truncate(len);
        self.replaced.retain_mut(|(offset, old)| {
            old.truncate(len.saturating_sub(*offset));
            !old.is_empty()
        });
    }

    /// How much of a write is there afterwards.
    fn written(&self, result: &io::Result<()>, bytes: &[u8]) -> usize {
        match &self.fuse {
            // A part of it still fits. How much is as good as random.
            Some(fuse) if result.is_err() && fuse.fault != Fault::Crash => {
                crc32fast::hash(bytes) as usize % (bytes.len() + 1)
            }
            _ => bytes.len(),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct MemDisk(Arc<Mutex<Disk>>);

impl MemDisk {
    pub fn with_bytes(bytes: Vec<u8>) -> Self {
        let synced = bytes.len();
        Self(Arc::new(Mutex::new(Disk {
            bytes,
            synced,
            ..Disk::default()
        })))
    }

    pub fn bytes(&self) -> Vec<u8> {
        lock(&self.0).bytes.clone()
    }

    pub(super) fn set_fuse(&self, fuse: &Fuse) {
        lock(&self.0).fuse = fuse.clone();
    }

    pub(super) fn fuse(&self) -> Fuse {
        lock(&self.0).fuse.clone()
    }

    /// Keeps a random part of the unsynced bytes and may damage it.
    pub(super) fn lose_power(&self, rng: &mut Rng) {
        let mut disk = lock(&self.0);
        let forgotten = std::mem::take(&mut disk.forgotten);
        if rng.below(4) > 0 {
            disk.bytes[forgotten].fill(0);
        }
        while let Some((offset, old)) = disk.replaced.pop() {
            // Any part of it can have reached the disk. Only the small files are written in place otherwise, and a
            // disk writes such a file at once.
            let is_reserved = old.iter().all(|b| *b == 0);
            let lost = match rng.below(2) {
                0 if !is_reserved => 0..0,
                0 => {
                    let from = rng.below(old.len() as u64 + 1) as usize;
                    from..from + rng.below((old.len() - from) as u64 + 1) as usize
                }
                _ => 0..old.len(),
            };
            disk.bytes[offset..][lost.clone()].copy_from_slice(&old[lost]);
        }
        let synced = disk.synced;
        let unsynced = disk.bytes.len() - synced;
        let keep = match rng.below(3) {
            0 => 0,
            1 => unsynced,
            _ => rng.below(unsynced as u64 + 1) as usize,
        };
        disk.bytes.truncate(synced + keep);
        if keep > 0 && rng.below(3) == 0 {
            let from = synced + rng.below(keep as u64) as usize;
            disk.bytes[from..].fill(0);
        }
        disk.synced = disk.bytes.len();
    }

    pub fn lose_power_with(&self, seed: u64) {
        self.lose_power(&mut Rng(seed));
    }

    /// Damages the file behind the back of the program.
    pub(super) fn damage(&self, change: impl FnOnce(&mut Vec<u8>)) {
        let mut disk = lock(&self.0);
        change(&mut disk.bytes);
        disk.synced = disk.bytes.len();
        disk.replaced.clear();
    }

    /// Takes back what was written, although it was synced.
    pub fn cut(&self, len: usize) {
        let mut disk = lock(&self.0);
        disk.cut(len);
        disk.synced = len;
        disk.forgotten = 0..0;
    }
}

impl Storage for MemDisk {
    fn len(&self) -> io::Result<u64> {
        Ok(lock(&self.0).bytes.len() as u64)
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let disk = lock(&self.0);
        burn(&disk.fuse, Operation::Read)?;
        let offset = offset as usize;
        buf.copy_from_slice(&disk.bytes[offset..offset + buf.len()]);
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut disk = lock(&self.0);
        let result = burn(&disk.fuse, Operation::Write);
        let written = disk.written(&result, bytes);
        disk.bytes.extend(&bytes[..written]);
        result
    }

    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut disk = lock(&self.0);
        let result = burn(&disk.fuse, Operation::Write);
        let bytes = &bytes[..disk.written(&result, bytes)];
        let place = offset as usize..offset as usize + bytes.len();
        if disk.bytes[place.clone()] != *bytes {
            let old = disk.bytes[place.clone()].to_vec();
            disk.replaced.push((place.start, old));
            disk.bytes[place].copy_from_slice(bytes);
        }
        result
    }

    fn reserve(&mut self, bytes: u64) -> io::Result<()> {
        self.append(&vec![0; bytes as usize])
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut disk = lock(&self.0);
        let result = burn(&disk.fuse, Operation::Sync);
        if result.is_err() {
            if disk.fuse.as_ref().is_some_and(|f| f.fault == Fault::Crash) {
                return result;
            }
            let start = match disk.forgotten.is_empty() {
                true => disk.synced,
                false => disk.forgotten.start.min(disk.synced),
            };
            let replaced = disk.replaced.iter().map(|(offset, _)| *offset);
            let start = replaced.fold(start, usize::min);
            disk.forgotten = start..disk.bytes.len();
        }
        disk.synced = disk.bytes.len();
        disk.replaced.clear();
        result
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        let mut disk = lock(&self.0);
        burn(&disk.fuse, Operation::Truncate)?;
        disk.cut(len as usize);
        disk.synced = disk.synced.min(len as usize);
        disk.forgotten.end = disk.forgotten.end.min(len as usize);
        disk.forgotten.start = disk.forgotten.start.min(len as usize);
        Ok(())
    }
}

type Files = BTreeMap<String, MemDisk>;

#[derive(Clone)]
enum Change {
    Put(String, MemDisk),
    Rename(String, String),
    Remove(String),
}

impl Change {
    /// Does nothing and returns false if a file that it needs is missing.
    fn apply(self, files: &mut Files) -> bool {
        match self {
            Self::Put(name, file) => {
                files.insert(name, file);
                true
            }
            Self::Rename(from, to) => match files.remove(&from) {
                Some(file) => {
                    files.insert(to, file);
                    true
                }
                None => false,
            },
            Self::Remove(name) => files.remove(&name).is_some(),
        }
    }
}

#[derive(Default)]
struct Names {
    files: Files,
    /// The files at the last sync, and the changes since then.
    synced: Files,
    unsynced: Vec<Change>,
    fuse: Fuse,
}

/// A directory in memory. A crash can undo any of the changes since the last sync, and keep others
/// that were made later.
#[derive(Clone, Default)]
pub(crate) struct MemDirectory(Arc<Mutex<Names>>);

impl MemDirectory {
    fn change(&self, change: Change) -> io::Result<()> {
        let mut names = lock(&self.0);
        burn(&names.fuse, Operation::Write)?;
        names.unsynced.push(change.clone());
        if change.apply(&mut names.files) {
            Ok(())
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }

    pub(super) fn lose_power(&self, rng: &mut Rng) {
        let mut names = lock(&self.0);
        let names = &mut *names;
        names.files = names.synced.clone();
        let kept_of_four = rng.below(5);
        for change in names.unsynced.drain(..) {
            if rng.below(4) < kept_of_four {
                change.apply(&mut names.files);
            }
        }
        names.synced = names.files.clone();
        for file in names.files.values() {
            file.lose_power(rng);
        }
    }

    pub(super) fn set_fuse(&self, fuse: &Fuse) {
        let mut names = lock(&self.0);
        names.fuse = fuse.clone();
        for file in names.files.values() {
            file.set_fuse(fuse);
        }
    }

    /// Lets this many operations succeed. For tests of the store alone.
    pub fn fail_after(&self, operations: Option<u64>) {
        self.set_fuse(&operations.and_then(|n| Countdown::new(Fault::Crash, n)));
    }

    pub fn lose_power_with(&self, seed: u64) {
        self.lose_power(&mut Rng(seed));
    }

    /// The files, which others can still change.
    pub(super) fn files(&self) -> Files {
        lock(&self.0).files.clone()
    }

    /// The content of all files.
    pub fn contents(&self) -> BTreeMap<String, Vec<u8>> {
        let names = lock(&self.0);
        let files = names.files.iter().map(|(n, f)| (n.clone(), f.bytes()));
        files.collect()
    }

    pub fn with_contents(contents: BTreeMap<String, Vec<u8>>) -> Self {
        let files = contents.into_iter();
        let files = files.map(|(name, bytes)| (name, MemDisk::with_bytes(bytes)));
        let files: Files = files.collect();
        Self(Arc::new(Mutex::new(Names {
            synced: files.clone(),
            files,
            ..Names::default()
        })))
    }
}

impl Directory for MemDirectory {
    fn list(&self) -> io::Result<Vec<String>> {
        Ok(lock(&self.0).files.keys().cloned().collect())
    }

    fn create(&self, name: &str) -> io::Result<StoredFile> {
        let file = MemDisk::default();
        lock(&file.0).fuse = lock(&self.0).fuse.clone();
        self.change(Change::Put(name.into(), file.clone()))?;
        Ok(Box::new(file))
    }

    fn open(&self, name: &str) -> io::Result<StoredFile> {
        let file = lock(&self.0).files.get(name).cloned();
        Ok(Box::new(file.ok_or(io::ErrorKind::NotFound)?))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.change(Change::Rename(from.into(), to.into()))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.change(Change::Remove(name.into()))
    }

    fn sync(&self) -> io::Result<()> {
        let mut names = lock(&self.0);
        burn(&names.fuse, Operation::Sync)?;
        names.synced = names.files.clone();
        names.unsynced.clear();
        Ok(())
    }
}
