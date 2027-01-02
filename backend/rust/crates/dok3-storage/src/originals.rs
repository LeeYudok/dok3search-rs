//! The original bytes of the documents, by their SHA-256 hash, in `originals.db`.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use dok3_core::Dok3Error;
use rusqlite::{Connection, OptionalExtension, params};

use crate::fsutil::storage_err;
use crate::parallel::in_parallel;
use crate::store::sha256_hex;

const ZSTD_LEVEL: i32 = 3;
/// Files or rows handled at a time, which bounds the memory.
const BATCH: usize = 500;

#[derive(Debug)]
pub(crate) struct Originals {
    db: Mutex<Db>,
}

#[derive(Debug)]
struct Db {
    conn: Connection,
    /// Hashes whose content was checked since the last change by another program.
    checked: HashSet<String>,
    version: i64,
}

/// Compressed original.
struct Packed(Vec<u8>);

impl Packed {
    fn new(bytes: &[u8]) -> Result<Self, Dok3Error> {
        zstd::stream::encode_all(bytes, ZSTD_LEVEL)
            .map(Self)
            .map_err(|e| storage_err("compress original", e))
    }

    /// The content, unless it is not what `hash` stands for.
    fn open(&self, hash: &str) -> Option<Vec<u8>> {
        zstd::stream::decode_all(&self.0[..])
            .ok()
            .filter(|bytes| sha256_hex(bytes) == hash)
    }
}

fn db_err(err: rusqlite::Error) -> Dok3Error {
    storage_err("originals.db", err)
}

fn insert(conn: &Connection, hash: &str, original: &Packed) -> Result<(), Dok3Error> {
    conn.prepare("INSERT OR REPLACE INTO originals (hash, content) VALUES (?1, ?2)")
        .and_then(|mut stmt| stmt.execute(params![hash, original.0]))
        .map(|_| ())
        .map_err(db_err)
}

impl Db {
    fn exists(&self, hash: &str) -> Result<bool, Dok3Error> {
        self.conn
            .prepare("SELECT 1 FROM originals WHERE hash = ?1")
            .and_then(|mut stmt| stmt.exists([hash]))
            .map_err(db_err)
    }

    fn packed(&self, hash: &str) -> Result<Option<Packed>, Dok3Error> {
        self.conn
            .query_row(
                "SELECT content FROM originals WHERE hash = ?1",
                [hash],
                |row| row.get(0).map(Packed),
            )
            .optional()
            .map_err(db_err)
    }
}

impl Originals {
    pub(crate) fn open(root: &Path) -> Result<Self, Dok3Error> {
        let conn = Connection::open(root.join("originals.db")).map_err(db_err)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS originals (
                 hash TEXT PRIMARY KEY,
                 content BLOB NOT NULL
             );",
        )
        .map_err(db_err)?;
        Ok(Self {
            db: Mutex::new(Db {
                conn,
                checked: HashSet::new(),
                version: 0,
            }),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Db>, Dok3Error> {
        self.db
            .lock()
            .map_err(|_| Dok3Error::Internal("originals lock poisoned".into()))
    }

    /// Takes over `objects/<hash>`, where earlier versions kept one file per original.
    /// Damaged files stay where they are.
    pub(crate) fn import_files(&self, dir: &Path) -> Result<(), Dok3Error> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(storage_err("read objects", err)),
        };
        let paths = entries
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("read objects", e))?;
        for batch in paths.chunks(BATCH) {
            let files = in_parallel(batch, |path| {
                let hash = path.file_name()?.to_str()?.to_string();
                let bytes = fs::read(path).ok()?;
                (sha256_hex(&bytes) == hash).then(|| Packed::new(&bytes).map(|file| (hash, file)))
            });
            let mut db = self.lock()?;
            let tx = db.conn.transaction().map_err(db_err)?;
            let mut moved = Vec::new();
            for (path, file) in batch.iter().zip(files) {
                if let Some(file) = file {
                    let (hash, original) = file?;
                    insert(&tx, &hash, &original)?;
                    moved.push(path);
                }
            }
            tx.commit().map_err(db_err)?;
            for path in moved {
                fs::remove_file(path).map_err(|e| storage_err("remove moved object", e))?;
            }
        }
        // Stays if there are damaged files.
        let _ = fs::remove_dir(dir);
        Ok(())
    }

    /// Adds the originals that are not there yet.
    /// Those that are there must be intact; they are never overwritten.
    pub(crate) fn add(&self, items: &[(String, &[u8])]) -> Result<(), Dok3Error> {
        let mut seen = HashSet::new();
        let mut new = Vec::new();
        {
            let db = self.lock()?;
            for (hash, bytes) in items {
                if !seen.insert(hash.as_str()) {
                    continue;
                }
                if !db.exists(hash)? {
                    new.push((hash, *bytes));
                } else if !db.checked.contains(hash)
                    && db.packed(hash)?.and_then(|o| o.open(hash)).is_none()
                {
                    return Err(damaged(hash));
                }
            }
        }
        let packed = in_parallel(&new, |(_, bytes)| Packed::new(bytes));
        let mut db = self.lock()?;
        let tx = db.conn.transaction().map_err(db_err)?;
        for ((hash, _), original) in new.iter().zip(packed) {
            insert(&tx, hash, &original?)?;
        }
        tx.commit().map_err(db_err)?;
        db.checked
            .extend(new.into_iter().map(|(hash, _)| hash.clone()));
        Ok(())
    }

    /// Stores an original, also over a damaged one.
    pub(crate) fn replace(&self, hash: &str, bytes: &[u8]) -> Result<(), Dok3Error> {
        insert(&self.lock()?.conn, hash, &Packed::new(bytes)?)
    }

    /// Reads an original and checks it against its hash.
    pub(crate) fn read(&self, hash: &str) -> Result<Vec<u8>, Dok3Error> {
        let packed = self.lock()?.packed(hash)?;
        packed
            .and_then(|original| original.open(hash))
            .ok_or_else(|| damaged(hash))
    }

    pub(crate) fn intact(&self, hash: &str) -> bool {
        self.read(hash).is_ok()
    }

    /// Returns the first of `hashes` whose original is missing or damaged. Unless `all`
    /// is set, originals checked before are not read again, as only this store writes here.
    pub(crate) fn find_damaged(
        &self,
        hashes: &[&str],
        all: bool,
    ) -> Result<Option<String>, Dok3Error> {
        let mut db = self.lock()?;
        let version = db
            .conn
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .map_err(db_err)?;
        if all || db.version != version {
            db.checked.clear();
            db.version = version;
        }
        let todo: Vec<&str> = hashes
            .iter()
            .copied()
            .filter(|hash| !db.checked.contains(*hash))
            .collect();
        for batch in todo.chunks(BATCH) {
            let rows = batch
                .iter()
                .map(|hash| db.packed(hash))
                .collect::<Result<Vec<_>, _>>()?;
            let pairs: Vec<_> = batch.iter().zip(rows).collect();
            let intact = in_parallel(&pairs, |(hash, row)| {
                row.as_ref().is_some_and(|row| row.open(hash).is_some())
            });
            for (hash, intact) in batch.iter().zip(intact) {
                if !intact {
                    return Ok(Some((*hash).to_string()));
                }
                db.checked.insert((*hash).to_string());
            }
        }
        Ok(None)
    }
}

fn damaged(hash: &str) -> Dok3Error {
    Dok3Error::Storage(format!("original '{hash}' failed integrity check"))
}
