//! File-backed original store, document metadata store, and durable change journal (P1-2).
//!
//! Layout under a storage root:
//! - `.store.lock` / `.journal.lock`: exclusive advisory locks preventing concurrent writers.
//! - `objects/<sha256 hex>`: immutable original bytes (content-addressed, atomic write + dir fsync).
//! - `meta.db`: document metadata, document text (each text once, compressed), and change events.
//!
//! See `docs/adr/0001-p1-file-storage-and-sqlite-migration.md` for the planned SQLite migration.

mod fsutil;
mod journal;
mod meta_db;
mod packed;
mod store;

pub use fsutil::file_stamp;
pub use journal::FileChangeJournal;
pub use store::{DocumentRef, FileDocumentStore, PutOutcome, content_hashes, content_revision};
