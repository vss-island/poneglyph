//! The few disk operations that a shard needs, behind traits so tests can inject crashes.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub(crate) enum StorageError {
    Io(io::Error),
    /// The log can't be history that this program wrote.
    Corrupt(String),
    /// A file of the store is damaged. The log still has everything that was in it.
    CorruptStore {
        file: String,
        detail: String,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Corrupt(detail) => write!(f, "corrupt log: {detail}"),
            Self::CorruptStore { file, detail } => write!(f, "corrupt store: {file}: {detail}"),
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// A file that only grows.
pub(crate) trait Storage {
    fn len(&self) -> io::Result<u64>;
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;
    /// Adds bytes at the end. They may be lost or torn by a crash until `sync` returns.
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// Writes bytes where there are already as many. If they are the same as before, this makes the next
    /// `sync` write them again.
    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()>;
    /// Adds this many zeros at the end. On most systems that is much faster than to write them.
    fn reserve(&mut self, bytes: u64) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}

impl Storage for File {
    fn len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    #[cfg(unix)]
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(self, buf, offset)
    }

    /// Moves the file's position, so only one thread can do it at a time.
    #[cfg(not(unix))]
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        static MOVING: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = MOVING
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut file = self;
        file.seek(SeekFrom::Start(offset))?;
        io::Read::read_exact(&mut file, buf)
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.seek(SeekFrom::End(0))?;
        self.write_all(bytes)
    }

    #[cfg(unix)]
    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(self, bytes, offset)
    }

    #[cfg(not(unix))]
    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.seek(SeekFrom::Start(offset))?;
        self.write_all(bytes)
    }

    fn reserve(&mut self, bytes: u64) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{FallocateFlags, fallocate};
            use rustix::process::{Resource, getrlimit};
            let len = Storage::len(self)?;
            // The system would end the process if it isn't told otherwise.
            let limit = getrlimit(Resource::Fsize).current;
            if limit.is_some_and(|limit| len + bytes > limit) {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            // Not every file system can do it.
            if fallocate(&*self, FallocateFlags::empty(), len, bytes).is_ok() {
                return Ok(());
            }
            // It can have done a part of it. Too much space would look like damage later.
            self.truncate(len)?;
        }
        self.append(&vec![0; usize::try_from(bytes).expect("it is small")])
    }

    fn sync(&mut self) -> io::Result<()> {
        self.sync_data()
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }
}

/// A file of a [`Directory`].
pub(crate) type StoredFile = Box<dyn Storage + Send + Sync>;

/// A directory without subdirectories. Creating, renaming and removing files may be undone by a
/// crash until `sync` returns.
pub(crate) trait Directory: Send + Sync {
    fn list(&self) -> io::Result<Vec<String>>;
    /// Makes an empty file, or empties the one that is there.
    fn create(&self, name: &str) -> io::Result<StoredFile>;
    fn open(&self, name: &str) -> io::Result<StoredFile>;
    /// Replaces `to` if it exists.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
}

/// A directory on the real disk.
pub(crate) struct FsDirectory(PathBuf);

impl FsDirectory {
    /// Opens the directory, and makes it if it doesn't exist.
    pub fn open(path: PathBuf) -> io::Result<Self> {
        if !path.try_exists()? {
            fs::create_dir(&path)?;
            sync_dir(path.parent().unwrap_or(Path::new(".")))?;
        }
        Ok(Self(path))
    }
}

impl Directory for FsDirectory {
    fn list(&self) -> io::Result<Vec<String>> {
        let names = fs::read_dir(&self.0)?.map(|file| {
            let name = file?.file_name();
            Ok(name.to_string_lossy().into_owned())
        });
        names.collect()
    }

    fn create(&self, name: &str) -> io::Result<StoredFile> {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(true);
        Ok(Box::new(options.open(self.0.join(name))?))
    }

    fn open(&self, name: &str) -> io::Result<StoredFile> {
        let mut options = OpenOptions::new();
        Ok(Box::new(
            options.read(true).write(true).open(self.0.join(name))?,
        ))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.0.join(from), self.0.join(to))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.0.join(name))
    }

    fn sync(&self) -> io::Result<()> {
        sync_dir(&self.0)
    }
}

/// Makes created and renamed files in `dir` survive a power loss.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}
