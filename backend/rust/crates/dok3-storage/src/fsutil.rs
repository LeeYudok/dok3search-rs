//! Small filesystem helpers shared by the store and journal.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use dok3_core::Dok3Error;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
const RENAME_RETRY_DELAYS_MS: [u64; 4] = [10, 20, 40, 80];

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

/// Renames `from` over `to`, backing off briefly on `PermissionDenied` (Windows AV/EDR scans).
pub(crate) fn rename_with_retry(from: &Path, to: &Path) -> Result<(), Dok3Error> {
    let mut attempt = 0usize;
    loop {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err)
                if err.kind() == std::io::ErrorKind::PermissionDenied
                    && attempt < RENAME_RETRY_DELAYS_MS.len() =>
            {
                thread::sleep(Duration::from_millis(RENAME_RETRY_DELAYS_MS[attempt]));
                attempt += 1;
            }
            Err(err) => return Err(storage_err("rename temp", err)),
        }
    }
}

/// Writes `bytes` to a sibling temp file, fsyncs it, renames over `path`, and fsyncs `dir`.
pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), Dok3Error> {
    let dir = path
        .parent()
        .ok_or_else(|| storage_err("atomic write", "path has no parent"))?;
    fs::create_dir_all(dir).map_err(|e| storage_err("create dir", e))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| storage_err("atomic write", "invalid file name"))?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    let result = (|| {
        let mut f = File::create(&tmp).map_err(|e| storage_err("create temp", e))?;
        f.write_all(bytes)
            .map_err(|e| storage_err("write temp", e))?;
        f.sync_all().map_err(|e| storage_err("fsync temp", e))?;
        rename_with_retry(&tmp, path)?;
        sync_dir(dir)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Atomically creates `path` with `bytes` only if `path` does not already exist.
/// Returns `Ok(true)` if newly created, `Ok(false)` if `path` already existed untouched.
pub(crate) fn atomic_write_if_absent(path: &Path, bytes: &[u8]) -> Result<bool, Dok3Error> {
    let dir = path
        .parent()
        .ok_or_else(|| storage_err("atomic create-if-absent", "path has no parent"))?;
    fs::create_dir_all(dir).map_err(|e| storage_err("create dir", e))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| storage_err("atomic create-if-absent", "invalid file name"))?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    let write_res = (|| {
        let mut f = File::create(&tmp).map_err(|e| storage_err("create temp", e))?;
        f.write_all(bytes)
            .map_err(|e| storage_err("write temp", e))?;
        f.sync_all().map_err(|e| storage_err("fsync temp", e))
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    match fs::hard_link(&tmp, path) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp);
            sync_dir(dir)?;
            Ok(true)
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp);
            Ok(false)
        }
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            Err(storage_err("link immutable object", err))
        }
    }
}

/// Files written between two flushes by [`write_new_objects`].
const OBJECT_BATCH: usize = 1024;
const OBJECT_WRITERS: usize = 8;

/// Creates many immutable files in `dir`, flushing per batch instead of per file.
/// Returns, per item, whether the file was created (`false`: the name was taken).
///
/// Contents are durable before any final name appears, as in [`atomic_write_if_absent`].
pub(crate) fn write_new_objects(
    dir: &Path,
    items: &[(String, &[u8])],
) -> Result<Vec<bool>, Dok3Error> {
    fs::create_dir_all(dir).map_err(|e| storage_err("create dir", e))?;
    let mut created = Vec::with_capacity(items.len());
    for batch in items.chunks(OBJECT_BATCH) {
        let mut temps: Vec<Option<PathBuf>> = vec![None; batch.len()];
        let result = write_object_batch(dir, batch, &mut temps, &mut created);
        for tmp in temps.iter().flatten() {
            let _ = fs::remove_file(tmp);
        }
        result?;
    }
    Ok(created)
}

fn write_object_batch(
    dir: &Path,
    batch: &[(String, &[u8])],
    temps: &mut [Option<PathBuf>],
    created: &mut Vec<bool>,
) -> Result<(), Dok3Error> {
    let share = batch.len().div_ceil(OBJECT_WRITERS);
    thread::scope(|scope| {
        let writers: Vec<_> = batch
            .chunks(share)
            .zip(temps.chunks_mut(share))
            .map(|(items, temps)| {
                scope.spawn(move || {
                    for ((name, bytes), slot) in items.iter().zip(temps) {
                        if dir.join(name).exists() {
                            continue;
                        }
                        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
                        let tmp = dir.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
                        let mut file =
                            File::create(&tmp).map_err(|e| storage_err("create temp", e))?;
                        *slot = Some(tmp);
                        file.write_all(bytes)
                            .map_err(|e| storage_err("write temp", e))?;
                        sync_contents(&file)?;
                    }
                    Ok(())
                })
            })
            .collect();
        writers.into_iter().try_for_each(|writer| {
            writer
                .join()
                .map_err(|_| Dok3Error::Internal("object writer panicked".into()))?
        })
    })?;

    if temps.iter().all(Option::is_none) {
        created.resize(created.len() + batch.len(), false);
        return Ok(());
    }
    // macOS: `sync_contents` only reached the drive cache; this empties it.
    #[cfg(target_os = "macos")]
    sync_dir(dir)?;
    for ((name, _), tmp) in batch.iter().zip(temps.iter()) {
        let Some(tmp) = tmp else {
            created.push(false);
            continue;
        };
        match fs::hard_link(tmp, dir.join(name)) {
            Ok(()) => created.push(true),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => created.push(false),
            Err(err) => return Err(storage_err("link immutable object", err)),
        }
    }
    sync_dir(dir)
}

/// Hands the file to the drive. `File::sync_all` on macOS also empties the
/// drive cache, which takes milliseconds per call; the batch does that once.
fn sync_contents(file: &File) -> Result<(), Dok3Error> {
    #[cfg(target_os = "macos")]
    return rustix::fs::fsync(file).map_err(|e| storage_err("fsync temp", e));
    #[cfg(not(target_os = "macos"))]
    file.sync_all().map_err(|e| storage_err("fsync temp", e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_new_objects_creates_keeps_and_cleans_up() {
        let dir = std::env::temp_dir().join(format!("dok3-objects-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("taken"), b"old").unwrap();
        let bodies: Vec<String> = (0..OBJECT_BATCH + 3).map(|i| format!("body {i}")).collect();
        let mut items: Vec<(String, &[u8])> = vec![("taken".into(), b"new")];
        items.extend(
            bodies
                .iter()
                .enumerate()
                .map(|(i, body)| (format!("o{i}"), body.as_bytes())),
        );
        items.push(("o0".into(), b"body 0"));

        let created = write_new_objects(&dir, &items).unwrap();
        assert_eq!(created.len(), items.len());
        assert!(!created[0] && !created[items.len() - 1]);
        assert!(created[1..items.len() - 1].iter().all(|c| *c));
        assert_eq!(fs::read(dir.join("taken")).unwrap(), b"old");
        for (i, body) in bodies.iter().enumerate() {
            assert_eq!(
                fs::read(dir.join(format!("o{i}"))).unwrap(),
                body.as_bytes()
            );
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), bodies.len() + 1);
        let _ = fs::remove_dir_all(&dir);
    }
}
