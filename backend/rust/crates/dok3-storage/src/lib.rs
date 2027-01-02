//! File-backed original store, document metadata store, and durable change journal (P1-2).
//!
//! Layout under a storage root:
//! - `.store.lock` / `.journal.lock`: exclusive advisory locks preventing concurrent writers.
//! - `originals.db`: original bytes by their SHA-256 hash, compressed and never overwritten.
//! - `meta.db`: document metadata, text that is not in the original, and change events.
//!
//! See `docs/adr/0001-p1-file-storage-and-sqlite-migration.md` for the planned SQLite migration.

mod fsutil;
mod journal;
mod meta_db;
mod originals;
mod packed;
mod parallel;
mod store;

pub use fsutil::file_stamp;
pub use journal::FileChangeJournal;
pub use parallel::{in_parallel, workers};
pub use store::{DocumentRef, FileDocumentStore, PutOutcome, content_hashes, content_revision};
