//! Content-addressed original store plus document metadata implementing `DocumentStorePort`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, RwLock};

use dok3_core::Dok3Error;
use dok3_domain::{
    CorpusCatalogEntry, Document, DocumentDetail, DocumentId, DocumentStorePort,
    OriginalDocumentPayload, Principal, RecommendedTerm, RevisionId, SectionCitation,
    SectionReadRequest, SectionReadResponse, SectionSummary, SourceId, build_corpus_catalog,
    build_recommended_terms,
};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::fsutil::{acquire_exclusive_lock, cleanup_stale_temps, storage_err};
use crate::meta_db::open_meta_db;
use crate::originals::Originals;
use crate::packed::{Row, compress_payload, header, pack, read_payload, unpack, unpack_header};
use crate::parallel::in_parallel;

/// Returns the canonical revision id (`sha256:<hex>`) for original bytes.
#[must_use]
pub fn content_revision(content: &[u8]) -> RevisionId {
    RevisionId::new(format!("sha256:{}", sha256_hex(content)))
}

pub(crate) fn sha256_hex(content: &[u8]) -> String {
    let digest = Sha256::digest(content);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// SHA-256 hex hashes of many contents, in order, computed on several threads.
#[must_use]
pub fn content_hashes(contents: &[&[u8]]) -> Vec<String> {
    in_parallel(contents, |content| sha256_hex(content))
}

/// Result of [`FileDocumentStore::put`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutOutcome {
    /// New document, changed metadata/sections, or healed object; carries the revision.
    Stored(RevisionId),
    /// Stored metadata and object file match identically; nothing was written.
    Unchanged(RevisionId),
}

impl PutOutcome {
    #[must_use]
    pub fn revision(&self) -> &RevisionId {
        match self {
            Self::Stored(r) | Self::Unchanged(r) => r,
        }
    }
}

/// What bookkeeping needs to know about a stored document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentRef {
    pub id: DocumentId,
    pub source_id: SourceId,
    pub revision_id: RevisionId,
}

/// Layout of the rows in `documents`, as `user_version` of `meta.db`.
const ROW_VERSION: i64 = 3;

/// File-backed store: originals in `originals.db`, metadata in `meta.db`.
#[derive(Debug)]
pub struct FileDocumentStore {
    _lock: File,
    root: PathBuf,
    /// The documents without their text, which would fill the memory.
    docs: RwLock<BTreeMap<String, Document>>,
    conn: Mutex<Connection>,
    originals: Originals,
}

impl FileDocumentStore {
    /// Opens (or creates) a store rooted at `root` under an exclusive `.store.lock`.
    pub fn open(root: &Path) -> Result<Self, Dok3Error> {
        fs::create_dir_all(root).map_err(|e| storage_err("create store", e))?;
        let lock = acquire_exclusive_lock(&root.join(".store.lock"))?;
        cleanup_stale_temps(root);
        let objects_dir = root.join("objects");
        cleanup_stale_temps(&objects_dir);

        let originals = Originals::open(root)?;
        originals.import_files(&objects_dir)?;
        let conn = open_meta_db(root)?;
        upgrade_documents(&conn, &originals)?;
        let mut docs = load_headers(&conn)?;
        let legacy_meta = root.join("documents.json");
        if docs.is_empty() && legacy_meta.is_file() {
            let raw = fs::read(&legacy_meta).map_err(|e| storage_err("read metadata", e))?;
            let legacy: BTreeMap<String, Document> =
                serde_json::from_slice(&raw).map_err(|e| storage_err("decode metadata", e))?;
            let rows = legacy
                .values()
                .map(|doc| Ok((header(doc), pack(doc, None)?)))
                .collect::<Result<Vec<_>, Dok3Error>>()?;
            save_changes_to_db(&conn, &rows, &[])?;
            let _ = fs::rename(&legacy_meta, root.join("documents.json.migrated"));
            docs = load_headers(&conn)?;
        }
        Ok(Self {
            _lock: lock,
            root: root.to_path_buf(),
            docs: RwLock::new(docs),
            conn: Mutex::new(conn),
            originals,
        })
    }

    /// Stores original bytes and metadata. `doc.revision_id` and `doc.content_hash`
    /// are derived from `content` (SHA-256) and override caller-provided values.
    ///
    /// If the content hash matches an intact object on disk, object writing is skipped,
    /// while metadata or section edits still persist. Corrupted existing objects are healed.
    pub fn put(&self, mut doc: Document, content: &[u8]) -> Result<PutOutcome, Dok3Error> {
        if doc.id.as_str().trim().is_empty() {
            return Err(Dok3Error::InvalidInput(
                "document id must not be empty".into(),
            ));
        }
        let hash = sha256_hex(content);
        let revision = RevisionId::new(format!("sha256:{hash}"));
        doc.revision_id = revision.clone();
        doc.content_hash = hash.clone();

        let mut docs = self.write()?;
        let intact = self.originals.intact(&hash);
        let row = pack(&doc, Some(content))?;
        let metadata_changed = self.row(&doc.id)?.as_ref() != Some(&row);
        if !metadata_changed && intact {
            return Ok(PutOutcome::Unchanged(revision));
        }
        if !intact {
            self.originals.replace(&hash, content)?;
        }
        if metadata_changed {
            self.store_changes(&mut docs, vec![(header(&doc), row)], &[])?;
        }
        Ok(PutOutcome::Stored(revision))
    }

    /// Removes document metadata. Returns `false` when the id was unknown.
    /// Original objects are kept (content-addressed, may be shared or audited).
    pub fn delete(&self, id: &DocumentId) -> Result<bool, Dok3Error> {
        Ok(!self.delete_all(std::slice::from_ref(id))?.is_empty())
    }

    /// Removes the metadata of many documents in one transaction and returns the
    /// ids that were known. Original objects are kept, as in [`Self::delete`].
    pub fn delete_all(&self, ids: &[DocumentId]) -> Result<Vec<DocumentId>, Dok3Error> {
        let mut docs = self.write()?;
        let known: Vec<DocumentId> = ids
            .iter()
            .filter(|id| docs.contains_key(id.as_str()))
            .cloned()
            .collect();
        if !known.is_empty() {
            self.store_changes(&mut docs, Vec::new(), &known)?;
        }
        Ok(known)
    }

    /// Reads original bytes for an authorized document, verifying the stored hash.
    pub fn read_original(
        &self,
        principal: &Principal,
        id: &DocumentId,
    ) -> Result<Vec<u8>, Dok3Error> {
        let doc = self.authorized(principal, id)?;
        self.originals.read(&doc.content_hash)
    }

    /// Returns an authorized copy of the stored domain [`Document`].
    pub fn get_stored_document(
        &self,
        principal: &Principal,
        id: &DocumentId,
    ) -> Result<Document, Dok3Error> {
        self.authorized(principal, id)?;
        self.stored(id)
    }

    /// Returns sorted document IDs currently tracked in metadata.
    pub fn document_ids(&self) -> Result<Vec<DocumentId>, Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        Ok(docs.keys().map(|id| DocumentId::new(id.clone())).collect())
    }

    /// Returns the stored SHA-256 hex content hash if `id` is currently tracked in metadata.
    pub fn existing_content_hash(&self, id: &DocumentId) -> Result<Option<String>, Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        Ok(docs.get(id.as_str()).map(|doc| doc.content_hash.clone()))
    }

    /// Stores original bytes without ever overwriting an existing original. One that is
    /// already there is verified, and any hash mismatch returns [`Dok3Error::Storage`].
    pub fn put_immutable(
        &self,
        mut doc: Document,
        content: &[u8],
    ) -> Result<PutOutcome, Dok3Error> {
        if doc.id.as_str().trim().is_empty() {
            return Err(Dok3Error::InvalidInput(
                "document id must not be empty".into(),
            ));
        }
        let hash = sha256_hex(content);
        let revision = RevisionId::new(format!("sha256:{hash}"));
        doc.revision_id = revision.clone();
        doc.content_hash = hash.clone();

        let mut docs = self.write()?;
        self.originals.add(&[(hash, content)])?;
        let row = pack(&doc, Some(content))?;
        if self.row(&doc.id)?.as_ref() == Some(&row) {
            return Ok(PutOutcome::Unchanged(revision));
        }
        self.store_changes(&mut docs, vec![(header(&doc), row)], &[])?;
        Ok(PutOutcome::Stored(revision))
    }

    /// Updates metadata for an existing document without touching its original,
    /// preserving stored original fields (`body`, `markdown`, `source_uri`, `content_hash`,
    /// `revision_id`). Fails with [`Dok3Error::Storage`] if the original is missing or corrupted.
    pub fn update_metadata(&self, mut doc: Document) -> Result<PutOutcome, Dok3Error> {
        if doc.id.as_str().trim().is_empty() {
            return Err(Dok3Error::InvalidInput(
                "document id must not be empty".into(),
            ));
        }
        let mut docs = self.write()?;
        let revision = docs
            .get(doc.id.as_str())
            .map(|known| known.revision_id.clone())
            .ok_or_else(|| Dok3Error::NotFound(format!("document '{}' not found", doc.id)))?;
        let row = self.pack_metadata(&mut doc)?;
        if self.row(&doc.id)?.as_ref() == Some(&row) {
            return Ok(PutOutcome::Unchanged(revision));
        }
        self.store_changes(&mut docs, vec![(header(&doc), row)], &[])?;
        Ok(PutOutcome::Stored(revision))
    }

    /// Gives `doc` the text and the original of the stored document with its id.
    fn pack_metadata(&self, doc: &mut Document) -> Result<Row, Dok3Error> {
        let existing = self.stored(&doc.id)?;
        doc.content_hash = existing.content_hash;
        doc.revision_id = existing.revision_id;
        doc.body = existing.body;
        doc.markdown = existing.markdown;
        doc.source_uri = existing.source_uri;
        pack(doc, Some(&self.originals.read(&doc.content_hash)?))
    }

    /// Returns id, source and revision of every document without copying the bodies.
    pub fn document_refs(&self) -> Result<Vec<DocumentRef>, Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        Ok(docs
            .values()
            .map(|doc| DocumentRef {
                id: doc.id.clone(),
                source_id: doc.source_id.clone(),
                revision_id: doc.revision_id.clone(),
            })
            .collect())
    }

    /// Checks that the originals of unchanged documents are present and intact. Unless
    /// `all` is set, those that were checked before are not read again.
    pub fn verify_originals(&self, docs: &[DocumentRef], all: bool) -> Result<(), Dok3Error> {
        let hashes: Vec<&str> = docs
            .iter()
            .map(|doc| {
                let revision = doc.revision_id.as_str();
                revision.strip_prefix("sha256:").unwrap_or(revision)
            })
            .collect();
        match self.originals.find_damaged(&hashes, all)? {
            None => Ok(()),
            Some(damaged) => {
                let doc = hashes.iter().position(|hash| *hash == damaged);
                Err(Dok3Error::Storage(format!(
                    "original for '{}' failed integrity check",
                    doc.map_or(damaged.as_str(), |i| docs[i].id.as_str())
                )))
            }
        }
    }

    /// Returns a copy of the document without an access check, for indexing.
    pub fn document(&self, id: &DocumentId) -> Result<Option<Document>, Dok3Error> {
        self.row(id)?
            .map(|row| unpack(&row, |hash| self.originals.read(hash)))
            .transpose()
    }

    /// Calls `visit` for every document, in no particular order, until it fails.
    /// Holds only one document in memory at a time.
    pub fn for_each_document<E: From<Dok3Error>>(
        &self,
        mut visit: impl FnMut(&Document) -> Result<(), E>,
    ) -> Result<(), E> {
        // A connection of its own, so that searches can use the other one meanwhile.
        let conn = open_meta_db(&self.root)?;
        visit_rows(&conn, |_, row| {
            visit(&unpack(&row, |hash| self.originals.read(hash))?)
        })
    }

    /// Persists a batch of scanned documents in a single `meta.db` transaction. An
    /// original, if given, is stored before; an existing one is never overwritten.
    pub fn sync_scanned_batch(
        &self,
        items: Vec<(Document, Option<Vec<u8>>)>,
    ) -> Result<Vec<(DocumentId, PutOutcome)>, Dok3Error> {
        if items
            .iter()
            .any(|(doc, _)| doc.id.as_str().trim().is_empty())
        {
            return Err(Dok3Error::InvalidInput(
                "document id must not be empty".into(),
            ));
        }
        let mut docs = self.write()?;
        let contents: Vec<&[u8]> = items
            .iter()
            .filter_map(|(_, bytes)| bytes.as_deref())
            .collect();
        let objects: Vec<(String, &[u8])> = content_hashes(&contents)
            .into_iter()
            .zip(contents)
            .collect();
        self.originals.add(&objects)?;
        drop(objects);

        let packed = in_parallel(&items, |(doc, bytes)| {
            let mut doc = doc.clone();
            let row = if let Some(bytes) = bytes {
                doc.content_hash = sha256_hex(bytes);
                doc.revision_id = RevisionId::new(format!("sha256:{}", doc.content_hash));
                pack(&doc, Some(bytes))?
            } else {
                self.pack_metadata(&mut doc)?
            };
            Ok::<_, Dok3Error>((header(&doc), row))
        });
        drop(items);

        let mut changed: BTreeMap<String, (Document, Row)> = BTreeMap::new();
        let mut outcomes = Vec::with_capacity(packed.len());
        for item in packed {
            let (doc, row) = item?;
            let revision = doc.revision_id.clone();
            let id = doc.id.clone();
            let same = match changed.get(id.as_str()) {
                Some((_, earlier)) => *earlier == row,
                None => docs.contains_key(id.as_str()) && self.row(&id)?.as_ref() == Some(&row),
            };
            if same {
                outcomes.push((id, PutOutcome::Unchanged(revision)));
            } else {
                changed.insert(id.as_str().to_string(), (doc, row));
                outcomes.push((id, PutOutcome::Stored(revision)));
            }
        }
        if !changed.is_empty() {
            self.store_changes(&mut docs, changed.into_values().collect(), &[])?;
        }
        Ok(outcomes)
    }

    fn connection(&self) -> Result<MutexGuard<'_, Connection>, Dok3Error> {
        self.conn
            .lock()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))
    }

    fn row(&self, id: &DocumentId) -> Result<Option<Row>, Dok3Error> {
        self.connection()?
            .query_row(
                "SELECT payload_json, body FROM documents WHERE id = ?1",
                [id.as_str()],
                |row| Ok((read_payload(row.get_ref(0)?), row.get(1)?)),
            )
            .optional()
            .map_err(|e| storage_err("read document", e))?
            .map(|(payload, body)| {
                Ok(Row {
                    payload: payload?,
                    body,
                })
            })
            .transpose()
    }

    fn stored(&self, id: &DocumentId) -> Result<Document, Dok3Error> {
        self.document(id)?
            .ok_or_else(|| Dok3Error::NotFound(format!("document '{id}' not found")))
    }

    /// Writes only the given rows, then applies them to `docs`.
    fn store_changes(
        &self,
        docs: &mut BTreeMap<String, Document>,
        upserts: Vec<(Document, Row)>,
        deletes: &[DocumentId],
    ) -> Result<(), Dok3Error> {
        let conn = self.connection()?;
        if let Err(err) = save_changes_to_db(&conn, &upserts, deletes) {
            if let Ok(on_disk) = load_headers(&conn) {
                *docs = on_disk;
            }
            return Err(err);
        }
        for id in deletes {
            docs.remove(id.as_str());
        }
        for (doc, _) in upserts {
            docs.insert(doc.id.as_str().to_string(), doc);
        }
        Ok(())
    }

    fn write(
        &self,
    ) -> Result<std::sync::RwLockWriteGuard<'_, BTreeMap<String, Document>>, Dok3Error> {
        self.docs
            .write()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))
    }

    /// The document without its text, if `principal` may see it.
    fn authorized(&self, principal: &Principal, id: &DocumentId) -> Result<Document, Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        let doc = docs
            .get(id.as_str())
            .ok_or_else(|| Dok3Error::NotFound(format!("document '{id}' not found")))?;
        if !principal.allows(&doc.acl_scope) {
            return Err(Dok3Error::Forbidden(format!(
                "principal '{}' is not permitted to access scope '{}'",
                principal.subject, doc.acl_scope
            )));
        }
        Ok(doc.clone())
    }
}

impl DocumentStorePort for FileDocumentStore {
    fn get_document(
        &self,
        principal: &Principal,
        id: &DocumentId,
    ) -> Result<DocumentDetail, Dok3Error> {
        self.authorized(principal, id)?;
        let doc = self.stored(id)?;
        Ok(DocumentDetail {
            sections: doc.sections.iter().map(SectionSummary::from).collect(),
            id: doc.id,
            revision_id: doc.revision_id,
            source_id: doc.source_id,
            source: doc.source,
            title: doc.title,
            summary: doc.summary,
            category: doc.category,
            topic: doc.topic,
            tag: doc.tag,
            tags: doc.tags,
            keywords: doc.keywords,
            language: doc.language,
            version: doc.version,
            date: doc.date,
            source_uri: doc.source_uri,
            sample_path: doc.sample_path,
            acl_scope: doc.acl_scope,
            body: doc.body,
            markdown: doc.markdown,
            formats: None,
        })
    }

    fn get_section(
        &self,
        principal: &Principal,
        req: &SectionReadRequest,
    ) -> Result<SectionReadResponse, Dok3Error> {
        let req = req.clone().normalized();
        self.authorized(principal, &req.document_id)?;
        let doc = self.stored(&req.document_id)?;
        let section = doc
            .sections
            .iter()
            .find(|s| s.section_id == req.section_id)
            .ok_or_else(|| {
                Dok3Error::NotFound(format!(
                    "section '{}' not found in document '{}'",
                    req.section_id, req.document_id
                ))
            })?;
        let cursor = req.cursor.unwrap_or(0);
        let total = section.body.chars().count();
        if cursor > total {
            return Err(Dok3Error::InvalidInput(format!(
                "section cursor {cursor} exceeds section length {total}"
            )));
        }
        let end = cursor.saturating_add(req.max_chars).min(total);
        let text: String = section
            .body
            .chars()
            .skip(cursor)
            .take(end - cursor)
            .collect();
        let truncated = end < total;
        Ok(SectionReadResponse {
            source_revision: doc.revision_id.clone(),
            heading_path: vec![doc.title.clone(), section.heading.clone()],
            citation: SectionCitation {
                source_uri: doc.source_uri.clone(),
                section: section.section_id.clone(),
                line_start: (section.line_start > 0).then_some(section.line_start),
                line_end: (section.line_end > 0).then_some(section.line_end),
            },
            text,
            next_cursor: truncated.then_some(end),
            truncated,
        })
    }

    fn get_original(
        &self,
        principal: &Principal,
        id: &DocumentId,
    ) -> Result<OriginalDocumentPayload, Dok3Error> {
        let doc = self.authorized(principal, id)?;
        let bytes = self.read_original(principal, id)?;
        let filename = doc
            .sample_path
            .as_deref()
            .and_then(|p| p.rsplit('/').next())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("document.txt")
            .to_string();
        Ok(OriginalDocumentPayload { filename, bytes })
    }

    fn document_count(&self) -> usize {
        self.docs.read().map_or(0, |d| d.len())
    }

    fn list_corpora(
        &self,
        principal: &Principal,
    ) -> Result<(usize, Vec<CorpusCatalogEntry>), Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        Ok(build_corpus_catalog(docs.values(), principal))
    }

    fn recommend_terms(
        &self,
        principal: &Principal,
        query: &str,
        category: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RecommendedTerm>, Dok3Error> {
        let docs = self
            .docs
            .read()
            .map_err(|_| Dok3Error::Internal("store lock poisoned".into()))?;
        Ok(build_recommended_terms(
            docs.values(),
            principal,
            query,
            category,
            limit,
        ))
    }
}

/// Calls `visit` with the id and the row of every document.
fn visit_rows<E: From<Dok3Error>>(
    conn: &Connection,
    mut visit: impl FnMut(String, Row) -> Result<(), E>,
) -> Result<(), E> {
    let read = |e| storage_err("read documents", e);
    let mut stmt = conn
        .prepare("SELECT id, payload_json, body FROM documents")
        .map_err(read)?;
    let mut rows = stmt.query([]).map_err(read)?;
    while let Some(row) = rows.next().map_err(read)? {
        let id = row.get(0).map_err(read)?;
        let payload = read_payload(row.get_ref(1).map_err(read)?)?;
        let body = row.get(2).map_err(read)?;
        visit(id, Row { payload, body })?;
    }
    Ok(())
}

fn load_headers(conn: &Connection) -> Result<BTreeMap<String, Document>, Dok3Error> {
    let mut docs = BTreeMap::new();
    visit_rows(conn, |id, row| {
        let doc = unpack_header(&row.payload)
            .map_err(|e| Dok3Error::Storage(format!("document '{id}': {e}")))?;
        docs.insert(id, doc);
        Ok(())
    })?;
    Ok(docs)
}

/// Rewrites the rows of earlier versions, which held the text again.
fn upgrade_documents(conn: &Connection, originals: &Originals) -> Result<(), Dok3Error> {
    let failed = |e| storage_err("upgrade meta.db", e);
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(failed)?;
    if version >= ROW_VERSION {
        return Ok(());
    }
    let tx = conn.unchecked_transaction().map_err(failed)?;
    if tx.prepare("SELECT body FROM documents LIMIT 0").is_err() {
        tx.execute_batch("ALTER TABLE documents ADD COLUMN body BLOB")
            .map_err(failed)?;
    }
    let ids: Vec<String> = tx
        .prepare("SELECT id FROM documents")
        .and_then(|mut stmt| stmt.query_map([], |row| row.get(0))?.collect())
        .map_err(failed)?;
    for id in &ids {
        let (payload, body) = tx
            .query_row(
                "SELECT payload_json, body FROM documents WHERE id = ?1",
                [id],
                |row| Ok((read_payload(row.get_ref(0)?), row.get(1)?)),
            )
            .map_err(failed)?;
        let row = Row {
            payload: payload?,
            body,
        };
        let doc = unpack(&row, |hash| originals.read(hash))?;
        let original = originals.read(&doc.content_hash).ok();
        let row = pack(&doc, original.as_deref())?;
        tx.execute(
            "UPDATE documents SET payload_json = ?2, body = ?3 WHERE id = ?1",
            params![id, compress_payload(&row.payload)?, row.body],
        )
        .map_err(failed)?;
    }
    tx.pragma_update(None, "user_version", ROW_VERSION)
        .map_err(failed)?;
    tx.commit().map_err(failed)?;
    if !ids.is_empty() {
        // Gives the space back. Without it the file only stays larger than it has to be.
        let _ = conn.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);");
    }
    Ok(())
}

fn save_changes_to_db(
    conn: &Connection,
    upserts: &[(Document, Row)],
    deletes: &[DocumentId],
) -> Result<(), Dok3Error> {
    let failed = |e| storage_err("write meta.db", e);
    let tx = conn.unchecked_transaction().map_err(failed)?;
    for id in deletes {
        tx.execute("DELETE FROM documents WHERE id = ?1", [id.as_str()])
            .map_err(failed)?;
    }
    {
        let mut stmt = tx
            .prepare("INSERT OR REPLACE INTO documents (id, source_id, content_hash, payload_json, body) VALUES (?1, ?2, ?3, ?4, ?5)")
            .map_err(failed)?;
        for (doc, row) in upserts {
            stmt.execute(params![
                doc.id.as_str(),
                doc.source_id.as_str(),
                doc.content_hash.as_str(),
                compress_payload(&row.payload)?,
                row.body
            ])
            .map_err(failed)?;
        }
    }
    tx.commit().map_err(failed)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use dok3_domain::{AclScope, Document, DocumentId, RevisionId, SourceId};

    use super::FileDocumentStore;

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "dok3_store_test_{label}_{}_{}",
                std::process::id(),
                TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn sample_doc(id: &str, body: &str) -> Document {
        Document {
            id: DocumentId::new(id),
            revision_id: RevisionId::new("placeholder"),
            source_id: SourceId::new("src"),
            source: "test".into(),
            title: id.into(),
            summary: String::new(),
            category: "guide".into(),
            topic: None,
            tag: "test".into(),
            tags: vec![],
            keywords: vec![],
            language: "en".into(),
            version: "1.0".into(),
            date: None,
            source_uri: format!("file:///{id}.md"),
            sample_path: None,
            acl_scope: AclScope::Public,
            content_hash: String::new(),
            body: body.into(),
            markdown: Some(body.into()),
            sections: vec![],
        }
    }

    #[test]
    fn document_ids_reflect_puts_and_deletes() {
        let dir = TempDir::new("list");
        let store = FileDocumentStore::open(&dir.0).unwrap();
        assert!(store.document_ids().unwrap().is_empty());

        store.put(sample_doc("b-doc", "second"), b"second").unwrap();
        store.put(sample_doc("a-doc", "first"), b"first").unwrap();
        assert_eq!(
            store.document_ids().unwrap(),
            vec![DocumentId::new("a-doc"), DocumentId::new("b-doc")]
        );

        assert!(store.delete(&DocumentId::new("a-doc")).unwrap());
        assert_eq!(
            store.document_ids().unwrap(),
            vec![DocumentId::new("b-doc")]
        );
    }
}
