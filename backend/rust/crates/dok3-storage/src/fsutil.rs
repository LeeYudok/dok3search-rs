//! Small filesystem helpers shared by the store and journal.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::Path;
use std::thread;
use std::time::Duration;

use dok3_core::Dok3Error;

/// Identifies the state of a file, so that equal stamps mean unchanged content. `None`
/// for a file touched in the last seconds: it may change again within the same clock tick.
#[must_use]
pub fn file_stamp(meta: &std::fs::Metadata) -> Option<String> {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    const SETTLED: Duration = Duration::from_secs(2);
    let modified = meta.modified().ok()?;
    #[cfg(unix)]
    let (changed, id) = {
        use std::os::unix::fs::MetadataExt;
        // Unlike the modification time, programs cannot set this one.
        let since_epoch = Duration::new(
            u64::try_from(meta.ctime()).ok()?,
            u32::try_from(meta.ctime_nsec()).ok()?,
        );
        (
            UNIX_EPOCH + since_epoch,
            format!("{}:{}", meta.dev(), meta.ino()),
        )
    };
    #[cfg(not(unix))]
    let (changed, id) = (meta.created().ok()?, String::new());
    let settled = |time: SystemTime| time.elapsed().is_ok_and(|age| age >= SETTLED);
    let nanos = |time: SystemTime| Some(time.duration_since(UNIX_EPOCH).ok()?.as_nanos());
    (settled(modified) && settled(changed)).then_some(())?;
    Some(format!(
        "{}:{}:{}:{id}",
        meta.len(),
        nanos(modified)?,
        nanos(changed)?
    ))
}

pub(crate) fn storage_err(context: &str, err: impl std::fmt::Display) -> Dok3Error {
    Dok3Error::Storage(format!("{context}: {err}"))
}

/// Acquires a non-blocking exclusive advisory file lock to enforce single-writer access.
pub(crate) fn acquire_exclusive_lock(path: &Path) -> Result<File, Dok3Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| storage_err("create lock dir", e))?;
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|e| storage_err("open writer lock", e))?;
    for delay_ms in [2u64, 5, 10] {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(delay_ms)),
            Err(TryLockError::Error(e)) => return Err(storage_err("acquire writer lock", e)),
        }
    }
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Dok3Error::Storage(format!(
            "writer lock '{}' is already held by another process or instance",
            path.display()
        ))),
        Err(TryLockError::Error(e)) => Err(storage_err("acquire writer lock", e)),
    }
}

/// Fsyncs a directory on Unix so newly created or renamed entries are durable.
pub(crate) fn sync_dir(dir: &Path) -> Result<(), Dok3Error> {
    #[cfg(unix)]
    {
        let handle = File::open(dir).map_err(|e| storage_err("open dir for fsync", e))?;
        handle.sync_all().map_err(|e| storage_err("fsync dir", e))?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Removes leftover `.tmp.` staging files left behind by interrupted atomic writes.
pub(crate) fn cleanup_stale_temps(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !name.starts_with('.') || !name.contains(".tmp.") {
            continue;
        }
        if entry.file_type().is_ok_and(|ft| ft.is_file()) {
            let _ = fs::remove_file(entry.path());
        }
    }
}
