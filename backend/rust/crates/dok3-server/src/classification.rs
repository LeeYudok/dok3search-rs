//! Deterministic offline rule-based document classification and immutable-original storage.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use dok3_connectors::SourceConfig;
use dok3_core::Dok3Error;
use dok3_domain::{
    ALLOWED_CLASSIFICATION_CATEGORIES, ClassificationSource, Document, DocumentClassification,
    DocumentId, MAX_CLASSIFICATION_TERMS, Principal, SourceId, UpdateClassificationRequest,
    normalize_classification_terms, validate_classification_category,
    validate_classification_summary,
};
use dok3_storage::content_revision;
use rusqlite::{Connection, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::corpus_meta::CorpusMetadataIndex;
use crate::llm_classifier::OfflineLlmClassifier;
use crate::persistence::now_ms;

const MAX_RULE_SUMMARY_CHARS: usize = 200;

/// Offline deterministic classifier deriving category, summary, tags, and keywords.
pub(crate) struct RuleClassifier;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuleOutput {
    pub category: String,
    pub summary: String,
    pub tags: Vec<String>,
    pub keywords: Vec<String>,
}

impl RuleClassifier {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn classify(doc: &Document, default_tag: &str) -> RuleOutput {
        Self::classify_with_defaults(doc, "guide", default_tag)
    }

    pub(crate) fn classify_with_defaults(
        doc: &Document,
        default_category: &str,
        default_tag: &str,
    ) -> RuleOutput {
        let path_lower = doc
            .sample_path
            .as_deref()
            .unwrap_or(&doc.source_uri)
            .to_ascii_lowercase();
        let title_lower = doc.title.to_lowercase();
        let body_lower = doc.body.to_lowercase();

        let category = classify_category(
            &path_lower,
            &title_lower,
            &doc.body,
            &body_lower,
            default_category,
        );
        let summary = summarize_document(&doc.title, &doc.body);
        let tags = extract_tags(doc, &category, default_tag, &path_lower, &body_lower);
        let keywords = extract_keywords(&doc.title, &doc.body, &doc.sections);

        RuleOutput {
            category,
            summary,
            tags,
            keywords,
        }
    }
}

fn classify_category(
    path_lower: &str,
    title_lower: &str,
    body_raw: &str,
    body_lower: &str,
    default_category: &str,
) -> String {
    if has_code_extension(path_lower) {
        return "code".to_string();
    }
    if contains_any(
        path_lower,
        &["policy/", "policies/", "security/", "compliance/"],
    ) || contains_any(
        title_lower,
        &["규정", "정책", "지침", "보안", "권한", "반입 기준", "보존"],
    ) {
        return "policy".to_string();
    }
    if contains_any(
        path_lower,
        &["design/", "adr/", "architecture/", "contracts/"],
    ) || contains_any(title_lower, &["설계", "아키텍처", "architecture", "계약"])
    {
        return "design".to_string();
    }
    if contains_any(path_lower, &["manual/", "runbook/", "ops/"])
        || contains_any(
            title_lower,
            &[
                "매뉴얼",
                "운영",
                "복구",
                "백업",
                "설치",
                "점검",
                "재시도",
                "롤백",
            ],
        )
    {
        return "manual".to_string();
    }
    if has_code_extension(path_lower)
        || contains_any(path_lower, &["code/", "api/", "src/", "reference/"])
        || contains_any(title_lower, &["api", "오류", "error", "sql", "쿼리"])
        || has_error_or_code_markers(body_raw, body_lower)
    {
        return "code".to_string();
    }
    let normalized = default_category.trim().to_ascii_lowercase();
    if ALLOWED_CLASSIFICATION_CATEGORIES.contains(&normalized.as_str()) {
        normalized
    } else {
        "guide".to_string()
    }
}

const CODE_FILE_EXTENSIONS: &[(&str, &str)] = &[
    (".rs", "rust"),
    (".java", "java"),
    (".go", "go"),
    (".sql", "sql"),
    (".jsp", "jsp"),
    (".ts", "typescript"),
    (".tsx", "typescript"),
    (".mts", "typescript"),
    (".cts", "typescript"),
    (".js", "javascript"),
    (".jsx", "javascript"),
    (".mjs", "javascript"),
    (".cjs", "javascript"),
    (".py", "python"),
];

fn has_code_extension(path_lower: &str) -> bool {
    CODE_FILE_EXTENSIONS
        .iter()
        .any(|(ext, _)| path_lower.ends_with(ext))
}

fn has_error_or_code_markers(body_raw: &str, body_lower: &str) -> bool {
    if body_raw.contains("ORA-") || body_raw.contains("```") {
        return true;
    }
    contains_any(
        body_lower,
        &[
            "pub fn ",
            "pub struct ",
            "impl ",
            "async fn ",
            "select ",
            "export function ",
            "export class ",
            "export interface ",
        ],
    )
}

fn summarize_document(title: &str, body: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || trimmed.starts_with("```")
            || trimmed.starts_with("---")
            || trimmed.starts_with('|')
        {
            continue;
        }
        let cleaned = strip_markdown_noise(trimmed);
        if cleaned.is_empty() || cleaned.eq_ignore_ascii_case(title.trim()) {
            continue;
        }
        parts.push(cleaned);
        if parts.iter().map(String::len).sum::<usize>() >= MAX_RULE_SUMMARY_CHARS {
            break;
        }
    }
    let joined = if parts.is_empty() {
        title.trim().to_string()
    } else {
        parts.join(" ")
    };
    truncate_chars(&joined, MAX_RULE_SUMMARY_CHARS)
}

fn strip_markdown_noise(line: &str) -> String {
    let mut out = line
        .trim_start_matches(['>', '-', '*', '+'])
        .trim()
        .replace('`', "");
    while let Some(open) = out.find('[') {
        let Some(mid) = out[open..].find("](").map(|i| open + i) else {
            break;
        };
        let Some(close) = out[mid + 2..].find(')').map(|i| mid + 2 + i) else {
            break;
        };
        let label = out[open + 1..mid].to_string();
        out.replace_range(open..=close, &label);
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    text.chars().take(max_chars).collect()
}

fn extract_tags(
    doc: &Document,
    category: &str,
    default_tag: &str,
    path_lower: &str,
    body_lower: &str,
) -> Vec<String> {
    let mut tags: Vec<String> = Vec::new();
    let mut push_unique = |candidate: &str| {
        let trimmed = candidate.trim();
        if trimmed.is_empty()
            || tags.len() >= MAX_CLASSIFICATION_TERMS
            || tags.iter().any(|t| t.eq_ignore_ascii_case(trimmed))
        {
            return;
        }
        tags.push(trimmed.to_string());
    };

    if !doc.language.trim().is_empty() {
        push_unique(&doc.language);
    }
    push_unique(category);

    let combined = format!("{path_lower} {} {body_lower}", doc.title.to_lowercase());
    let domain_tags = [
        ("rust", "rust"),
        ("cargo", "cargo"),
        ("tantivy", "tantivy"),
        ("tokio", "tokio"),
        ("axum", "axum"),
        ("sqlite", "sqlite"),
        ("oracle", "oracle"),
        ("postgres", "postgres"),
        ("mcp", "mcp"),
        ("react", "react"),
        ("spring", "spring"),
        ("nextjs", "nextjs"),
        ("보안", "보안"),
        ("색인", "색인"),
        ("세대", "세대전환"),
        ("운영", "운영"),
        ("매뉴얼", "매뉴얼"),
    ];
    for (needle, label) in domain_tags {
        let matched = if needle.is_ascii() {
            combined
                .split(|c: char| !c.is_alphanumeric())
                .any(|w| w == needle)
        } else {
            combined.contains(needle)
        };
        if matched {
            push_unique(label);
        }
    }
    for &(ext, label) in CODE_FILE_EXTENSIONS {
        if path_lower.ends_with(ext) {
            push_unique(label);
        }
    }
    if path_lower.ends_with(".tsx") || path_lower.ends_with(".jsx") {
        push_unique("react");
    }
    if path_lower.contains("/app/")
        && (path_lower.ends_with("/page.tsx")
            || path_lower.ends_with("/layout.tsx")
            || path_lower.ends_with("/route.ts"))
    {
        push_unique("nextjs");
    }
    if path_lower.ends_with(".html") || path_lower.ends_with(".htm") {
        push_unique("html");
    }
    if !default_tag.trim().is_empty() {
        push_unique(default_tag);
    }
    tags
}

fn push_keyword(keywords: &mut Vec<String>, token: &str) {
    let trimmed = token.trim_matches(|c: char| !c.is_alphanumeric() && c != '_' && c != '-');
    if trimmed.chars().count() < 2
        || is_stopword(trimmed)
        || keywords.len() >= MAX_CLASSIFICATION_TERMS
        || keywords.iter().any(|k| k.eq_ignore_ascii_case(trimmed))
    {
        return;
    }
    keywords.push(trimmed.to_string());
}

fn extract_keywords(
    title: &str,
    body: &str,
    sections: &[dok3_domain::DocumentSection],
) -> Vec<String> {
    let mut keywords: Vec<String> = Vec::new();

    // Prioritize section headings and title tokens.
    for word in title.split_whitespace() {
        push_keyword(&mut keywords, word);
    }
    for sec in sections {
        for word in sec.heading.split_whitespace() {
            push_keyword(&mut keywords, word);
        }
    }
    // Extract high-signal error codes, env vars, and snake/camel code identifiers from body.
    for raw in body.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-') {
        let is_signal = raw.starts_with("ORA-")
            || raw.starts_with("DOK3_")
            || (raw.contains('_') && raw.len() >= 4)
            || has_internal_uppercase(raw);
        if is_signal {
            push_keyword(&mut keywords, raw);
        }
    }
    for word in body.split_whitespace() {
        if keywords.len() >= MAX_CLASSIFICATION_TERMS {
            break;
        }
        push_keyword(&mut keywords, word);
    }
    keywords
}

fn has_internal_uppercase(token: &str) -> bool {
    let mut chars = token.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_lowercase() && chars.any(|c| c.is_ascii_uppercase())
}

fn is_stopword(token: &str) -> bool {
    let lower = token.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "the"
            | "and"
            | "for"
            | "with"
            | "this"
            | "that"
            | "from"
            | "into"
            | "are"
            | "was"
            | "will"
            | "have"
            | "not"
            | "use"
            | "const"
            | "let"
            | "var"
            | "function"
            | "class"
            | "interface"
            | "type"
            | "enum"
            | "export"
            | "import"
            | "default"
            | "async"
            | "await"
            | "return"
            | "public"
            | "private"
            | "protected"
            | "static"
            | "fn"
            | "pub"
            | "struct"
            | "trait"
            | "impl"
            | "mod"
            | "func"
            | "def"
            | "method"
            | "string"
            | "number"
            | "boolean"
            | "void"
            | "있는"
            | "하는"
            | "합니다"
            | "입니다"
            | "있습니다"
            | "대한"
            | "통해"
            | "위한"
            | "에서"
            | "으로"
    )
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

#[derive(Debug, Clone, Serialize)]
struct ClassificationAuditEntry {
    timestamp_ms: u64,
    document_id: String,
    principal: String,
    action: String,
    source: ClassificationSource,
    manual_locked: bool,
    category: String,
    content_hash: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ClassificationDisk {
    records: BTreeMap<String, DocumentClassification>,
    #[serde(default)]
    pending_index_sync: BTreeSet<String>,
}

/// Durable storage for document classification (`classifications.db`) and audit trail (`classification_audit.jsonl`).
pub(crate) struct ClassificationStore {
    db: Connection,
    audit_path: PathBuf,
    records: BTreeMap<String, DocumentClassification>,
    pending_index_sync: BTreeSet<String>,
    llm: Option<Arc<OfflineLlmClassifier>>,
    /// Ids of records changed in memory by a sync pass but not yet on disk.
    unsaved: BTreeSet<String>,
    unsaved_audit: Vec<ClassificationAuditEntry>,
    /// By source id: what has already been worked through.
    processed: HashMap<String, ProcessedSource>,
}

/// The files of a source whose documents are up to date, by document id. Holds only as
/// long as everything else a document is made from stays equal, see [`processing_basis`].
#[derive(Default)]
struct ProcessedSource {
    basis: String,
    files: HashMap<String, ProcessedFile>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcessedFile {
    pub(crate) content_hash: String,
    /// Equal as long as the file has not been touched. `None` if that cannot be told.
    pub(crate) stamp: Option<String>,
}

/// Identifies what a document is made from apart from its file: the settings of the
/// source, the manifests next to the files, and this program.
pub(crate) fn processing_basis(config: &SourceConfig, corpus: &CorpusMetadataIndex) -> String {
    static PROGRAM: OnceLock<String> = OnceLock::new();
    let program = PROGRAM.get_or_init(|| {
        let file = std::env::current_exe().and_then(fs::metadata).ok();
        let state = file.and_then(|meta| Some((meta.len(), meta.modified().ok()?)));
        // An unknown program never equals an earlier one.
        state.map_or_else(
            || format!("{}:{}", std::process::id(), now_ms()),
            |state| format!("{state:?}"),
        )
    });
    let inputs = format!("{program}\n{config:?}\n{}", corpus.describe());
    content_revision(inputs.as_bytes()).as_str().to_string()
}

fn db_err(err: rusqlite::Error) -> String {
    format!("classifications.db: {err}")
}

fn forget_processed(tx: &Transaction<'_>, document_id: &str) -> Result<(), String> {
    tx.execute(
        "DELETE FROM processed_files WHERE document_id = ?1",
        [document_id],
    )
    .map(|_| ())
    .map_err(db_err)
}

/// Stores records and marks them as not yet in the search index.
fn put_records<'a>(
    tx: &Transaction<'_>,
    records: impl Iterator<Item = &'a DocumentClassification>,
) -> Result<(), String> {
    let mut put = tx
        .prepare("INSERT OR REPLACE INTO classifications (id, record_json) VALUES (?1, ?2)")
        .map_err(db_err)?;
    let mut mark = tx
        .prepare("INSERT OR IGNORE INTO pending_index_sync (id) VALUES (?1)")
        .map_err(db_err)?;
    for record in records {
        let id = record.document_id.as_str();
        let json = serde_json::to_string(record)
            .map_err(|err| format!("failed to serialize classification: {err}"))?;
        put.execute([id, &json]).map_err(db_err)?;
        mark.execute([id]).map_err(db_err)?;
    }
    Ok(())
}

impl ClassificationStore {
    pub(crate) fn open(storage_dir: &Path) -> Result<Self, String> {
        fs::create_dir_all(storage_dir)
            .map_err(|err| format!("failed to create '{}': {err}", storage_dir.display()))?;
        let db = Connection::open(storage_dir.join("classifications.db")).map_err(db_err)?;
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS classifications (
                 id TEXT PRIMARY KEY,
                 record_json TEXT NOT NULL
             ) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS pending_index_sync (id TEXT PRIMARY KEY) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS processed_sources (
                 source_id TEXT PRIMARY KEY,
                 basis TEXT NOT NULL
             ) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS processed_files (
                 document_id TEXT PRIMARY KEY,
                 source_id TEXT NOT NULL,
                 content_hash TEXT NOT NULL,
                 stamp TEXT
             ) WITHOUT ROWID;",
        )
        .map_err(db_err)?;
        let mut store = Self {
            db,
            audit_path: storage_dir.join("classification_audit.jsonl"),
            records: BTreeMap::new(),
            pending_index_sync: BTreeSet::new(),
            llm: None,
            unsaved: BTreeSet::new(),
            unsaved_audit: Vec::new(),
            processed: HashMap::new(),
        };
        store.load()?;
        if store.records.is_empty() {
            store.import_json(&storage_dir.join("classifications.json"))?;
        }
        Ok(store)
    }

    fn load(&mut self) -> Result<(), String> {
        let mut stmt = self
            .db
            .prepare("SELECT id, record_json FROM classifications")
            .map_err(db_err)?;
        let mut rows = stmt.query([]).map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            let id: String = row.get(0).map_err(db_err)?;
            let json: String = row.get(1).map_err(db_err)?;
            let record = serde_json::from_str(&json)
                .map_err(|err| format!("failed to decode classification of '{id}': {err}"))?;
            self.records.insert(id, record);
        }
        self.pending_index_sync = self
            .db
            .prepare("SELECT id FROM pending_index_sync")
            .and_then(|mut stmt| stmt.query_map([], |row| row.get(0))?.collect())
            .map_err(db_err)?;

        let mut stmt = self
            .db
            .prepare("SELECT source_id, basis FROM processed_sources")
            .map_err(db_err)?;
        let mut rows = stmt.query([]).map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            let basis = row.get(1).map_err(db_err)?;
            let files = HashMap::new();
            self.processed.insert(
                row.get(0).map_err(db_err)?,
                ProcessedSource { basis, files },
            );
        }
        let mut stmt = self
            .db
            .prepare("SELECT source_id, document_id, content_hash, stamp FROM processed_files")
            .map_err(db_err)?;
        let mut rows = stmt.query([]).map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            let source_id: String = row.get(0).map_err(db_err)?;
            if let Some(source) = self.processed.get_mut(&source_id) {
                let file = ProcessedFile {
                    content_hash: row.get(2).map_err(db_err)?,
                    stamp: row.get(3).map_err(db_err)?,
                };
                source.files.insert(row.get(1).map_err(db_err)?, file);
            }
        }
        Ok(())
    }

    /// Takes over the file that earlier versions rewrote as a whole for every change.
    fn import_json(&mut self, path: &Path) -> Result<(), String> {
        let raw = match fs::read(path) {
            Ok(raw) => raw,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(format!("failed to read {}: {err}", path.display())),
        };
        let disk = serde_json::from_slice::<ClassificationDisk>(&raw)
            .map_err(|err| format!("failed to decode {}: {err}", path.display()))?;
        let tx = self.db.transaction().map_err(db_err)?;
        put_records(&tx, disk.records.values())?;
        tx.execute("DELETE FROM pending_index_sync", [])
            .map_err(db_err)?;
        for id in &disk.pending_index_sync {
            tx.execute("INSERT INTO pending_index_sync (id) VALUES (?1)", [id])
                .map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;
        self.records = disk.records;
        self.pending_index_sync = disk.pending_index_sync;
        let _ = fs::rename(path, path.with_extension("json.migrated"));
        Ok(())
    }

    pub(crate) fn with_llm_classifier(mut self, llm: Option<Arc<OfflineLlmClassifier>>) -> Self {
        self.llm = llm;
        self
    }

    /// Takes the files of a source that need no new pass if they are unchanged.
    /// The caller gives the new list back with [`Self::set_processed`] on success.
    pub(crate) fn take_processed(
        &mut self,
        source_id: &SourceId,
        basis: &str,
    ) -> HashMap<String, ProcessedFile> {
        self.processed
            .remove(source_id.as_str())
            // A failed model call falls back to rules and is tried again on the next pass.
            .filter(|known| known.basis == basis && self.llm.is_none())
            .map(|known| known.files)
            .unwrap_or_default()
    }

    /// Replaces `before`, the list from [`Self::take_processed`], by `files`.
    pub(crate) fn set_processed(
        &mut self,
        source_id: &SourceId,
        basis: String,
        before: &HashMap<String, ProcessedFile>,
        files: HashMap<String, ProcessedFile>,
    ) -> Result<(), String> {
        let source = source_id.as_str();
        let tx = self.db.transaction().map_err(db_err)?;
        if before.is_empty() || self.llm.is_some() {
            tx.execute("DELETE FROM processed_files WHERE source_id = ?1", [source])
                .map_err(db_err)?;
        }
        if self.llm.is_some() {
            return tx.commit().map_err(db_err);
        }
        tx.execute(
            "INSERT OR REPLACE INTO processed_sources (source_id, basis) VALUES (?1, ?2)",
            [source, &basis],
        )
        .map_err(db_err)?;
        {
            let mut put = tx
                .prepare(
                    "INSERT OR REPLACE INTO processed_files (source_id, document_id, content_hash, stamp) VALUES (?1, ?2, ?3, ?4)",
                )
                .map_err(db_err)?;
            for (id, file) in &files {
                if before.get(id) != Some(file) {
                    put.execute(params![source, id, file.content_hash, file.stamp])
                        .map_err(db_err)?;
                }
            }
            for id in before.keys().filter(|id| !files.contains_key(*id)) {
                forget_processed(&tx, id)?;
            }
        }
        tx.commit().map_err(db_err)?;
        self.processed
            .insert(source.to_string(), ProcessedSource { basis, files });
        Ok(())
    }

    pub(crate) fn is_manual_locked(&self, id: &DocumentId) -> bool {
        self.records
            .get(id.as_str())
            .is_some_and(|rec| rec.manual_locked)
    }

    pub(crate) fn get(&self, id: &DocumentId) -> Option<DocumentClassification> {
        self.records.get(id.as_str()).cloned()
    }

    pub(crate) fn pending_index_ids(&self) -> HashSet<String> {
        self.pending_index_sync.iter().cloned().collect()
    }

    pub(crate) fn is_pending_index_sync(&self, id: &DocumentId) -> bool {
        self.pending_index_sync.contains(id.as_str())
    }

    pub(crate) fn clear_pending_index_sync(&mut self, id: &DocumentId) -> Result<(), String> {
        if !self.pending_index_sync.contains(id.as_str()) {
            return Ok(());
        }
        self.db
            .execute(
                "DELETE FROM pending_index_sync WHERE id = ?1",
                [id.as_str()],
            )
            .map_err(db_err)?;
        self.pending_index_sync.remove(id.as_str());
        Ok(())
    }

    pub(crate) fn clear_all_pending_index_sync(&mut self) -> Result<(), String> {
        if self.pending_index_sync.is_empty() {
            return Ok(());
        }
        self.db
            .execute("DELETE FROM pending_index_sync", [])
            .map_err(db_err)?;
        self.pending_index_sync.clear();
        Ok(())
    }

    /// Applies either existing manual classification (when `manual_locked`) or deterministic rule
    /// classification to `doc` before storing it, and saves the record.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn apply_during_sync(
        &mut self,
        doc: &mut Document,
        default_tag: &str,
        content_hash: &str,
    ) -> Result<(), String> {
        self.apply_during_sync_with_defaults(doc, "guide", default_tag, content_hash)?;
        self.flush()
    }

    /// Like [`Self::apply_during_sync`], but the caller must [`Self::flush`] before it
    /// stores the documents. A pass saves many records at once.
    pub(crate) fn apply_during_sync_with_defaults(
        &mut self,
        doc: &mut Document,
        default_category: &str,
        default_tag: &str,
        content_hash: &str,
    ) -> Result<(), String> {
        let rule = RuleClassifier::classify_with_defaults(doc, default_category, default_tag);
        self.apply_during_sync_with_rule(doc, rule, content_hash)
    }

    /// Like [`Self::apply_during_sync_with_defaults`] with the result of the rules for `doc`.
    pub(crate) fn apply_during_sync_with_rule(
        &mut self,
        doc: &mut Document,
        rule: RuleOutput,
        content_hash: &str,
    ) -> Result<(), String> {
        if let Some(existing) = self.records.get(doc.id.as_str()).cloned()
            && existing.manual_locked
        {
            apply_classification_to_doc(doc, &existing);
            if existing.content_hash != content_hash {
                let mut updated = existing;
                updated.content_hash = content_hash.to_string();
                updated.updated_at_ms = now_ms();
                self.stage_record(updated, "sync_preserve_manual");
            }
            return Ok(());
        }

        if let Some(llm) = self.llm.as_ref() {
            if let Some(existing) = self.records.get(doc.id.as_str()).cloned()
                && !existing.manual_locked
                && existing.source == ClassificationSource::Agent
                && existing.content_hash == content_hash
            {
                apply_classification_to_doc(doc, &existing);
                return Ok(());
            }
            if let Ok(agent_out) = llm.classify(doc) {
                let next = DocumentClassification {
                    document_id: doc.id.clone(),
                    summary: agent_out.summary,
                    category: agent_out.category,
                    tags: agent_out.tags,
                    keywords: agent_out.keywords,
                    source: ClassificationSource::Agent,
                    manual_locked: false,
                    updated_at_ms: now_ms(),
                    content_hash: content_hash.to_string(),
                };
                self.save_record(next.clone(), "system", "agent_classify")?;
                apply_classification_to_doc(doc, &next);
                return Ok(());
            }
        }

        let unchanged = self.records.get(doc.id.as_str()).is_some_and(|existing| {
            !existing.manual_locked
                && existing.source == ClassificationSource::Rule
                && existing.category == rule.category
                && existing.summary == rule.summary
                && existing.tags == rule.tags
                && existing.keywords == rule.keywords
                && existing.content_hash == content_hash
        });

        let record = if unchanged {
            self.records.get(doc.id.as_str()).cloned().unwrap()
        } else {
            let next = DocumentClassification {
                document_id: doc.id.clone(),
                summary: rule.summary,
                category: rule.category,
                tags: rule.tags,
                keywords: rule.keywords,
                source: ClassificationSource::Rule,
                manual_locked: false,
                updated_at_ms: now_ms(),
                content_hash: content_hash.to_string(),
            };
            self.stage_record(next.clone(), "rule_classify");
            next
        };
        apply_classification_to_doc(doc, &record);
        Ok(())
    }

    pub(crate) fn prune_deleted(&mut self, live_ids: &HashSet<String>) -> Result<(), String> {
        let stale: Vec<String> = self
            .records
            .keys()
            .filter(|id| !live_ids.contains(id.as_str()))
            .cloned()
            .collect();
        let stale_pending: Vec<String> = self
            .pending_index_sync
            .iter()
            .filter(|id| !live_ids.contains(id.as_str()))
            .cloned()
            .collect();
        if stale.is_empty() && stale_pending.is_empty() {
            return Ok(());
        }
        let tx = self.db.transaction().map_err(db_err)?;
        for id in &stale {
            tx.execute("DELETE FROM classifications WHERE id = ?1", [id])
                .map_err(db_err)?;
        }
        for id in &stale_pending {
            tx.execute("DELETE FROM pending_index_sync WHERE id = ?1", [id])
                .map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;
        for id in &stale {
            self.records.remove(id);
        }
        for id in &stale_pending {
            self.pending_index_sync.remove(id);
        }
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn update_manual(
        &mut self,
        doc: &mut Document,
        default_tag: &str,
        principal: &Principal,
        req: &UpdateClassificationRequest,
    ) -> Result<DocumentClassification, Dok3Error> {
        self.update_manual_with_defaults(doc, "guide", default_tag, principal, req)
    }

    pub(crate) fn update_manual_with_defaults(
        &mut self,
        doc: &mut Document,
        default_category: &str,
        default_tag: &str,
        principal: &Principal,
        req: &UpdateClassificationRequest,
    ) -> Result<DocumentClassification, Dok3Error> {
        let next = if req.reset_to_rule {
            let rule = RuleClassifier::classify_with_defaults(doc, default_category, default_tag);
            DocumentClassification {
                document_id: doc.id.clone(),
                summary: rule.summary,
                category: rule.category,
                tags: rule.tags,
                keywords: rule.keywords,
                source: ClassificationSource::Rule,
                manual_locked: false,
                updated_at_ms: now_ms(),
                content_hash: doc.content_hash.clone(),
            }
        } else {
            let summary = match &req.summary {
                Some(raw) => validate_classification_summary(raw)?,
                None => doc.summary.clone(),
            };
            let category = match &req.category {
                Some(raw) => validate_classification_category(raw)?,
                None => validate_classification_category(&doc.category)?,
            };
            let tags = match &req.tags {
                Some(raw) => normalize_classification_terms("tags", raw)?,
                None => doc.tags.clone(),
            };
            let keywords = match &req.keywords {
                Some(raw) => normalize_classification_terms("keywords", raw)?,
                None => doc.keywords.clone(),
            };
            DocumentClassification {
                document_id: doc.id.clone(),
                summary,
                category,
                tags,
                keywords,
                source: ClassificationSource::Manual,
                manual_locked: true,
                updated_at_ms: now_ms(),
                content_hash: doc.content_hash.clone(),
            }
        };

        let action = if req.reset_to_rule {
            "reset_to_rule"
        } else {
            "manual_update"
        };
        self.save_record(next.clone(), &principal.subject, action)
            .map_err(Dok3Error::Storage)?;
        apply_classification_to_doc(doc, &next);
        Ok(next)
    }

    fn save_record(
        &mut self,
        record: DocumentClassification,
        principal: &str,
        action: &str,
    ) -> Result<(), String> {
        let key = record.document_id.as_str().to_string();
        let tx = self.db.transaction().map_err(db_err)?;
        put_records(&tx, std::iter::once(&record))?;
        forget_processed(&tx, &key)?;
        tx.commit().map_err(db_err)?;
        for known in self.processed.values_mut() {
            known.files.remove(&key);
        }
        let audit = audit_entry(&record, principal, action);
        self.pending_index_sync.insert(key.clone());
        self.records.insert(key, record);
        self.append_audit(&[audit])
    }

    fn stage_record(&mut self, record: DocumentClassification, action: &str) {
        self.unsaved_audit
            .push(audit_entry(&record, "system", action));
        let key = record.document_id.as_str().to_string();
        self.pending_index_sync.insert(key.clone());
        self.unsaved.insert(key.clone());
        self.records.insert(key, record);
    }

    /// Makes staged records durable. After an error they stay staged for the next call.
    pub(crate) fn flush(&mut self) -> Result<(), String> {
        if self.unsaved.is_empty() {
            return Ok(());
        }
        let tx = self.db.transaction().map_err(db_err)?;
        let unsaved = self.unsaved.iter().filter_map(|id| self.records.get(id));
        put_records(&tx, unsaved)?;
        tx.commit().map_err(db_err)?;
        self.append_audit(&self.unsaved_audit)?;
        self.unsaved_audit.clear();
        self.unsaved.clear();
        Ok(())
    }

    fn append_audit(&self, entries: &[ClassificationAuditEntry]) -> Result<(), String> {
        if let Some(parent) = self.audit_path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                format!("failed to create audit dir '{}': {err}", parent.display())
            })?;
        }
        let mut lines = Vec::new();
        for entry in entries {
            serde_json::to_writer(&mut lines, entry)
                .map_err(|err| format!("failed to serialize classification audit: {err}"))?;
            lines.push(b'\n');
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.audit_path)
            .map_err(|err| format!("failed to open {}: {err}", self.audit_path.display()))?;
        file.write_all(&lines)
            .map_err(|err| format!("failed to write {}: {err}", self.audit_path.display()))?;
        file.sync_all()
            .map_err(|err| format!("failed to sync {}: {err}", self.audit_path.display()))?;
        Ok(())
    }
}

fn audit_entry(
    record: &DocumentClassification,
    principal: &str,
    action: &str,
) -> ClassificationAuditEntry {
    ClassificationAuditEntry {
        timestamp_ms: record.updated_at_ms,
        document_id: record.document_id.as_str().to_string(),
        principal: principal.to_string(),
        action: action.to_string(),
        source: record.source,
        manual_locked: record.manual_locked,
        category: record.category.clone(),
        content_hash: record.content_hash.clone(),
    }
}

pub(crate) fn apply_classification_to_doc(
    doc: &mut Document,
    classification: &DocumentClassification,
) {
    doc.summary = classification.summary.clone();
    doc.category = classification.category.clone();
    doc.tags = classification.tags.clone();
    doc.keywords = classification.keywords.clone();
    if let Some(primary) = doc
        .tags
        .iter()
        .find(|tag| !matches!(tag.as_str(), "ko" | "en"))
        .or_else(|| doc.tags.first())
    {
        doc.tag = primary.clone();
    } else {
        doc.tag = doc.category.clone();
    }
}

pub(crate) fn classification_from_doc(doc: &Document) -> DocumentClassification {
    DocumentClassification {
        document_id: doc.id.clone(),
        summary: doc.summary.clone(),
        category: doc.category.clone(),
        tags: doc.tags.clone(),
        keywords: doc.keywords.clone(),
        source: ClassificationSource::Rule,
        manual_locked: false,
        updated_at_ms: 0,
        content_hash: doc.content_hash.clone(),
    }
}

#[cfg(test)]
mod tests {
    use dok3_domain::{AclScope, DocumentSection, RevisionId, SectionId};

    use super::*;

    fn sample_doc(id: &str, path: &str, title: &str, body: &str, lang: &str) -> Document {
        Document {
            id: DocumentId::new(id),
            revision_id: RevisionId::new("sha256:abc"),
            source_id: SourceId::new("local-markdown"),
            source: "Local Markdown".to_string(),
            title: title.to_string(),
            summary: String::new(),
            category: "guide".to_string(),
            topic: None,
            tag: "docs".to_string(),
            tags: vec![lang.to_string()],
            keywords: Vec::new(),
            language: lang.to_string(),
            version: "v1".to_string(),
            date: None,
            source_uri: format!("file:///{path}"),
            sample_path: Some(path.to_string()),
            acl_scope: AclScope::Public,
            content_hash: "abc".to_string(),
            body: body.to_string(),
            markdown: Some(body.to_string()),
            sections: vec![DocumentSection {
                section_id: SectionId::new("sec-1"),
                heading: title.to_string(),
                anchor: "sec-1".to_string(),
                order: 1,
                line_start: 1,
                line_end: 5,
                body: body.to_string(),
            }],
        }
    }

    #[test]
    fn rule_classifier_assigns_categories_tags_and_keywords_deterministically() {
        let manual = sample_doc(
            "m1",
            "manual/backup-runbook.md",
            "인덱스 백업 및 복구 매뉴얼",
            "# 인덱스 백업 및 복구 매뉴얼\n\n`DOK3_DATA_DIR` 세대 디렉터리를 확인하고 스냅샷을 백업합니다.\n",
            "ko",
        );
        let out_manual = RuleClassifier::classify(&manual, "docs");
        assert_eq!(out_manual.category, "manual");
        assert!(out_manual.summary.contains("DOK3_DATA_DIR"));
        assert!(out_manual.tags.contains(&"ko".to_string()));
        assert!(out_manual.keywords.iter().any(|k| k == "DOK3_DATA_DIR"));
        assert!(out_manual.tags.len() <= MAX_CLASSIFICATION_TERMS);
        assert!(out_manual.keywords.len() <= MAX_CLASSIFICATION_TERMS);

        let code = sample_doc(
            "c1",
            "notes/oracle-errors.md",
            "ORA-00904 조회 오류 대응",
            "# ORA-00904 조회 오류 대응\n\n```sql\nSELECT account_id FROM accounts;\n```\n\n`getAccountList` 호출 시 바인딩 컬럼명을 점검합니다.\n",
            "ko",
        );
        let out_code = RuleClassifier::classify(&code, "docs");
        assert_eq!(out_code.category, "code");
        assert!(out_code.keywords.iter().any(|k| k == "ORA-00904"));
        assert!(out_code.keywords.iter().any(|k| k == "getAccountList"));

        let policy = sample_doc(
            "p1",
            "policy/retention.md",
            "자료 반입 보안 규정",
            "# 자료 반입 보안 규정\n\n외부 링크 클릭을 제한하고 해시를 검증합니다.\n",
            "ko",
        );
        assert_eq!(RuleClassifier::classify(&policy, "docs").category, "policy");
    }

    #[test]
    fn manual_classification_preserves_original_and_survives_sync_until_reset() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ClassificationStore::open(dir.path()).unwrap();
        let mut doc = sample_doc(
            "d1",
            "guides/intro.md",
            "Rust 입문 안내",
            "# Rust 입문 안내\n\n소유권과 대여 규칙을 설명합니다.\n",
            "ko",
        );
        let original_body = doc.body.clone();
        let original_markdown = doc.markdown.clone();
        let original_uri = doc.source_uri.clone();
        let original_hash = doc.content_hash.clone();

        store.apply_during_sync(&mut doc, "docs", "abc").unwrap();
        assert_eq!(doc.category, "guide");
        assert!(!store.get(&doc.id).unwrap().manual_locked);

        let admin = Principal::local_admin();
        let updated = store
            .update_manual(
                &mut doc,
                "docs",
                &admin,
                &UpdateClassificationRequest {
                    summary: Some("수동 지정 요약".to_string()),
                    category: Some("manual".to_string()),
                    tags: Some(vec!["rust".to_string(), "수동".to_string()]),
                    keywords: Some(vec!["ownership".to_string()]),
                    reset_to_rule: false,
                },
            )
            .unwrap();
        assert_eq!(updated.source, ClassificationSource::Manual);
        assert!(updated.manual_locked);
        assert_eq!(doc.body, original_body);
        assert_eq!(doc.markdown, original_markdown);
        assert_eq!(doc.source_uri, original_uri);
        assert_eq!(doc.content_hash, original_hash);

        // Subsequent sync keeps manual overrides.
        let mut resynced = sample_doc(
            "d1",
            "guides/intro.md",
            "Rust 입문 안내",
            "# Rust 입문 안내\n\n소유권과 대여 규칙을 설명합니다.\n",
            "ko",
        );
        store
            .apply_during_sync(&mut resynced, "docs", "abc")
            .unwrap();
        assert_eq!(resynced.category, "manual");
        assert_eq!(resynced.summary, "수동 지정 요약");
        assert_eq!(resynced.tags, vec!["rust", "수동"]);

        // Reset restores deterministic rule classification.
        let reset = store
            .update_manual(
                &mut resynced,
                "docs",
                &admin,
                &UpdateClassificationRequest {
                    reset_to_rule: true,
                    ..UpdateClassificationRequest::default()
                },
            )
            .unwrap();
        assert_eq!(reset.source, ClassificationSource::Rule);
        assert!(!reset.manual_locked);
        assert_eq!(resynced.category, "guide");
        assert!(dir.path().join("classification_audit.jsonl").is_file());
    }

    #[test]
    fn records_of_earlier_versions_are_taken_over() {
        let dir = tempfile::tempdir().unwrap();
        let record = |id: &str| DocumentClassification {
            document_id: DocumentId::new(id),
            summary: "요약".into(),
            category: "manual".into(),
            tags: vec!["ko".into()],
            keywords: vec![],
            source: ClassificationSource::Manual,
            manual_locked: true,
            updated_at_ms: 1,
            content_hash: "abc".into(),
        };
        let json = serde_json::json!({
            "records": { "s:a": record("s:a"), "s:b": record("s:b") },
            "pending_index_sync": ["s:b"],
        });
        fs::write(dir.path().join("classifications.json"), json.to_string()).unwrap();
        // The second time they come from the database.
        for _ in 0..2 {
            let store = ClassificationStore::open(dir.path()).unwrap();
            assert_eq!(store.get(&DocumentId::new("s:a")), Some(record("s:a")));
            assert!(!store.is_pending_index_sync(&DocumentId::new("s:a")));
            assert!(store.is_pending_index_sync(&DocumentId::new("s:b")));
            assert!(!dir.path().join("classifications.json").exists());
        }
    }

    #[test]
    fn processed_files_survive_a_restart_and_follow_changes() {
        let dir = tempfile::tempdir().unwrap();
        let source = SourceId::new("s");
        let file = |hash: &str| ProcessedFile {
            content_hash: hash.into(),
            stamp: Some(format!("stamp of {hash}")),
        };
        let files = |list: &[(&str, &str)]| {
            list.iter()
                .map(|(id, hash)| ((*id).to_string(), file(hash)))
                .collect::<HashMap<_, _>>()
        };
        let first = files(&[("s:a", "1"), ("s:b", "1"), ("s:c", "1")]);
        let second = files(&[("s:a", "1"), ("s:b", "2"), ("s:d", "1")]);

        let mut store = ClassificationStore::open(dir.path()).unwrap();
        let none = store.take_processed(&source, "x");
        assert!(none.is_empty());
        store
            .set_processed(&source, "x".into(), &none, first.clone())
            .unwrap();
        let before = store.take_processed(&source, "x");
        assert_eq!(before, first);
        store
            .set_processed(&source, "x".into(), &before, second.clone())
            .unwrap();
        drop(store);

        let mut store = ClassificationStore::open(dir.path()).unwrap();
        assert_eq!(store.take_processed(&source, "x"), second);
        drop(store);

        // A document classified by hand is worked through again, also after a restart.
        let mut store = ClassificationStore::open(dir.path()).unwrap();
        let mut doc = sample_doc("s:a", "a.md", "A", "본문", "ko");
        let reset = UpdateClassificationRequest {
            reset_to_rule: true,
            ..UpdateClassificationRequest::default()
        };
        store
            .update_manual(&mut doc, "docs", &Principal::local_admin(), &reset)
            .unwrap();
        drop(store);
        let mut store = ClassificationStore::open(dir.path()).unwrap();
        let left = store.take_processed(&source, "x");
        assert!(!left.contains_key("s:a") && left.contains_key("s:b"));
        drop(store);

        // Nothing holds when the settings or the program differ.
        let mut store = ClassificationStore::open(dir.path()).unwrap();
        assert!(store.take_processed(&source, "y").is_empty());
    }
}
