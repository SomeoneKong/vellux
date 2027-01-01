use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::path::PathBuf;

/// Cross-platform OS-level exclusive file lock guard using Rust stdlib `File::lock` / `File::try_lock`
/// (`flock` on Unix, `LockFileEx` on Windows). Released automatically on drop or process crash.
#[derive(Debug)]
pub struct OsFileLockGuard {
    file: File,
    path: PathBuf,
}

impl OsFileLockGuard {
    /// Acquires a blocking OS-level exclusive lock on `lock_path`.
    pub fn acquire(lock_path: &Path) -> io::Result<Self> {
        let file = open_lock_file(lock_path)?;
        file.lock()?;
        Ok(Self {
            file,
            path: lock_path.to_path_buf(),
        })
    }

    /// Attempts to acquire an OS-level exclusive lock without blocking.
    /// Returns `Ok(None)` if another process/guard currently holds the lock.
    pub fn try_acquire(lock_path: &Path) -> io::Result<Option<Self>> {
        let file = open_lock_file(lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self {
                file,
                path: lock_path.to_path_buf(),
            })),
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(err)) => Err(err),
        }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for OsFileLockGuard {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn open_lock_file(lock_path: &Path) -> io::Result<File> {
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)?;
    }
    OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_exclusive_lock_blocks_second_holder_until_dropped()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("commit.lock");

        let guard1 = OsFileLockGuard::acquire(&lock_path)?;
        let second = OsFileLockGuard::try_acquire(&lock_path)?;
        assert!(second.is_none());
        drop(guard1);

        let third = OsFileLockGuard::try_acquire(&lock_path)?;
        assert!(third.is_some());
        Ok(())
    }
}
