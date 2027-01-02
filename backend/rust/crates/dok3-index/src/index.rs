//! Single-writer Tantivy index, manual reader reload, and `SearchPort` adapter.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Mutex, RwLock};

use dok3_analyzer::{
    AnalyzeOptions, EMBEDDING_DIM, SectionCandidate, analyze_text, cosine_similarity, embed_text,
    english_forms, expand_synonyms, is_chosung_query, is_english_phrasing,
    select_matched_section_id, word_spans,
};
use dok3_core::Dok3Error;
use dok3_domain::{
    AclScope, CategoryCount, Document, DocumentId, FacetCount, FileBatchRequest, FileBatchResult,
    FileLookupEntry, GenerationId, Principal, ReaderState, SearchHit, SearchMode, SearchPort,
    SearchRequest, SearchResponse, SearchSnapshotMeta, SearchSort, SectionId, Sequence, SourceId,
    TopicCount, svcid_of,
};
use tantivy::collector::TopDocs;
use tantivy::directory::MmapDirectory;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, EmptyQuery, FuzzyTermQuery, Occur, PhrasePrefixQuery,
    PhraseQuery, Query, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Schema};
use tantivy::store::{Compressor, ZstdCompressor};
use tantivy::{
    Directory, Index, IndexReader, IndexSettings, IndexWriter, ReloadPolicy, Searcher,
    TantivyDocument, Term,
};

use crate::any_words::AnyWordsQuery;
use crate::matches::{MatchCollector, Matches};
use crate::queue::{QueuedDocument, Waiting, text_bytes};
use crate::schema::{
    IndexFields, SCHEMA_VERSION, StoredHitMeta, build_schema, is_identifier_char, read_stored_str,
    register_tokenizers, snippet_source, to_tantivy_document,
};
use crate::similar::similar_terms;
use crate::tokenizer::WORD_STRIDE;

/// Memory before the writer cuts a segment. Every segment costs several flushes and
/// later merges, so a small value makes a full build slow.
const WRITER_HEAP_BYTES: usize = 128_000_000;
/// For all threads of a full build together.
const BUILD_HEAP_BYTES: usize = 256_000_000;
const MIN_WRITER_HEAP_BYTES: usize = 15_000_000;

/// Tantivy's own files next to the segments.
const META_FILE: &str = "meta.json";
const MANAGED_FILE: &str = ".managed.json";

/// Ranks another inflection of a word below the word itself.
const FORM_BOOST: f32 = 0.8;
/// For words two edits away from a mistyped one.
const FAR_BOOST: f32 = 0.5;
/// For words such as "how" and "the" in a sentence.
const PHRASING_BOOST: f32 = 0.5;
/// How many words an open-ended phrase may end in.
const MAX_PHRASE_ENDINGS: u32 = 1024;

type QueryClause = (Occur, Box<dyn Query>);

/// What one run of a query finds.
struct Evaluated {
    /// With the category and topic filters.
    query: BooleanQuery,
    total_unfiltered: usize,
    category_counts: Vec<CategoryCount>,
    topic_counts: Vec<TopicCount>,
    total: usize,
    top_docs: Vec<(f32, tantivy::DocAddress)>,
}

/// Up to this many best documents are collected while counting.
const MAX_COUNTED_TOP: usize = 1000;

type FieldWeights = [(Field, f32); 6];

const DEFAULT_CATEGORIES: &[(&str, &str)] = &[
    ("guide", "개발 가이드"),
    ("manual", "운영 매뉴얼"),
    ("code", "코드 레퍼런스"),
    ("policy", "내부 규정"),
    ("design", "dok3search-design"),
];

const DEFAULT_TOPICS: &[(&str, &str)] = &[("rust", "Rust"), ("go", "Go")];

/// Tantivy-backed search index with a single serialized writer and manual reader reloads.
pub struct TantivyIndex {
    /// `None` for an index in memory.
    dir: Option<PathBuf>,
    fields: IndexFields,
    writer: Mutex<IndexWriter<QueuedDocument>>,
    waiting: Waiting,
    reader: IndexReader,
    snapshot: RwLock<SearchSnapshotMeta>,
    embeddings: RwLock<HashMap<String, [f32; EMBEDDING_DIM]>>,
}

impl std::fmt::Debug for TantivyIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TantivyIndex")
            .field("snapshot", &self.snapshot())
            .field("doc_count", &self.doc_count())
            .finish()
    }
}

impl TantivyIndex {
    /// Creates an in-memory RAM index for fast unit/contract tests.
    pub fn create_in_ram(generation_id: GenerationId) -> Result<Self, Dok3Error> {
        let (schema, fields) = build_schema();
        let index = Index::create_in_ram(schema);
        Self::finish_init(index, fields, generation_id, None)
    }

    /// Opens an existing disk index at `dir` or initializes a new one with the schema.
    pub fn open_or_create(dir: &Path, generation_id: GenerationId) -> Result<Self, Dok3Error> {
        fs::create_dir_all(dir)
            .map_err(|e| Dok3Error::Index(format!("failed to create index dir: {e}")))?;
        let (schema, fields) = build_schema();
        let directory = MmapDirectory::open(dir)
            .map_err(|e| Dok3Error::Index(format!("failed to open index dir: {e}")))?;
        let settings = IndexSettings {
            docstore_compression: Compressor::Zstd(ZstdCompressor::default()),
            ..IndexSettings::default()
        };
        let exists = Index::exists(&directory)
            .map_err(|e| Dok3Error::Index(format!("failed to open index dir: {e}")))?;
        let opened = if exists {
            Index::open(directory)
        } else {
            Index::create(directory, schema, settings)
        };
        let index = opened.map_err(|e| {
            Dok3Error::Index(format!(
                "failed to open/create Tantivy index (expected schema v{SCHEMA_VERSION}): {e}"
            ))
        })?;
        let reconciled = reconcile_fields(&index.schema(), fields)?;
        let mut opened = Self::finish_init(index, reconciled, generation_id, None)?;
        opened.dir = Some(dir.to_path_buf());
        Ok(opened)
    }

    /// Uses `threads` threads for the documents that follow. Every thread leaves a segment
    /// of its own, so this is for many documents at once.
    pub fn use_writer_threads(&self, threads: usize) -> Result<(), Dok3Error> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
        let index = writer.index().clone();
        let fail = |e| Dok3Error::Index(format!("failed to open index writer: {e}"));
        // There can be only one writer at a time. This one goes to memory meanwhile.
        let spare = Index::create_in_ram(index.schema())
            .writer_with_num_threads(1, MIN_WRITER_HEAP_BYTES)
            .map_err(fail)?;
        drop(std::mem::replace(&mut *writer, spare));
        *writer = index
            .writer_with_num_threads(threads, BUILD_HEAP_BYTES)
            .map_err(fail)?;
        Ok(())
    }

    /// Starts a new generation in the empty directory `dir` from what this index has
    /// committed. Segment files never change once written, so they are hard-linked
    /// (or copied where the file system has no links) instead of indexed again.
    pub fn derive(&self, dir: &Path, generation_id: GenerationId) -> Result<Self, Dok3Error> {
        let fail = |what: &str, err: String| Dok3Error::Index(format!("failed to {what}: {err}"));
        let writer = self
            .writer
            .lock()
            .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
        let source = writer.index();
        let read_meta = || {
            source
                .directory()
                .atomic_read(Path::new(META_FILE))
                .map_err(|e| fail("read index meta", e.to_string()))
        };
        fs::create_dir_all(dir).map_err(|e| fail("create index dir", e.to_string()))?;

        // A background merge may replace segments while they are being linked.
        // The metadata tells: it is the same before and after.
        let meta = read_meta()?;
        let segments: HashSet<String> = source
            .searchable_segment_metas()
            .map_err(|e| fail("list segments", e.to_string()))?
            .iter()
            .map(|segment| segment.id().uuid_string())
            .collect();
        let from = self
            .dir
            .as_deref()
            .ok_or_else(|| fail("derive index", "it is not on disk".to_string()))?;
        let mut files = HashSet::from([META_FILE.to_string()]);
        for entry in fs::read_dir(from).map_err(|e| fail("list index dir", e.to_string()))? {
            let entry = entry.map_err(|e| fail("list index dir", e.to_string()))?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            // Segment files are named <segment id>.<component>.
            if !name
                .split_once('.')
                .is_some_and(|(id, _)| segments.contains(id))
            {
                continue;
            }
            let to = dir.join(&name);
            if fs::hard_link(entry.path(), &to).is_err() {
                fs::copy(entry.path(), &to).map_err(|e| fail("copy segment", e.to_string()))?;
            }
            files.insert(name);
        }
        if read_meta()? != meta {
            return Err(fail("derive index", "its segments changed".to_string()));
        }
        drop(writer);

        let managed =
            serde_json::to_vec(&files).map_err(|e| fail("encode managed files", e.to_string()))?;
        fs::write(dir.join(MANAGED_FILE), managed)
            .and_then(|()| fs::write(dir.join(META_FILE), &meta))
            .map_err(|e| fail("write index meta", e.to_string()))?;
        let directory =
            MmapDirectory::open(dir).map_err(|e| fail("open index dir", e.to_string()))?;
        let index = Index::open(directory).map_err(|e| fail("open index", e.to_string()))?;
        let fields = reconcile_fields(&index.schema(), self.fields)?;
        let embeddings = self
            .embeddings
            .read()
            .map_err(|_| Dok3Error::Internal("embeddings lock poisoned".to_string()))?
            .clone();
        let mut derived = Self::finish_init(index, fields, generation_id, Some(embeddings))?;
        derived.dir = Some(dir.to_path_buf());
        Ok(derived)
    }

    fn finish_init(
        index: Index,
        fields: IndexFields,
        generation_id: GenerationId,
        embeddings: Option<HashMap<String, [f32; EMBEDDING_DIM]>>,
    ) -> Result<Self, Dok3Error> {
        register_tokenizers(&index);
        let writer = index
            .writer_with_num_threads(1, WRITER_HEAP_BYTES)
            .map_err(|e| Dok3Error::Index(format!("failed to open index writer: {e}")))?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| Dok3Error::Index(format!("failed to open index reader: {e}")))?;

        let snapshot = SearchSnapshotMeta {
            generation_id,
            epoch: 1,
            schema_version: SCHEMA_VERSION,
            acl_policy_version: 1,
            applied_change_sequence: Sequence::new(0),
            reader_state: ReaderState::Ready,
        };

        let embeddings =
            embeddings.unwrap_or_else(|| load_embeddings_from_reader(&reader, &fields));

        Ok(Self {
            dir: None,
            fields,
            writer: Mutex::new(writer),
            waiting: Waiting::default(),
            reader,
            snapshot: RwLock::new(snapshot),
            embeddings: RwLock::new(embeddings),
        })
    }

    /// Idempotently upserts `doc` by deleting any prior document with the same `document_id`.
    /// Changes become searchable after [`Self::commit_and_reload`].
    pub fn upsert_document(&self, doc: &Document) -> Result<(), Dok3Error> {
        if doc.id.as_str().trim().is_empty() {
            return Err(Dok3Error::InvalidInput(
                "document_id must not be empty".to_string(),
            ));
        }
        let tv_doc = to_tantivy_document(&self.fields, doc)?;
        let emb_input = format!(
            "{} {} {} {}",
            doc.title,
            doc.summary,
            doc.tags.join(" "),
            doc.keywords.join(" ")
        );
        let vec = embed_text(&emb_input);
        let text = [
            self.fields.body,
            self.fields.body_ngram,
            self.fields.hit_payload,
        ];
        let bytes = text_bytes(&tv_doc, &text);
        let tv_doc = self.waiting.admit(tv_doc, bytes);
        {
            let writer = self
                .writer
                .lock()
                .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
            writer.delete_term(Term::from_field_text(
                self.fields.document_id,
                doc.id.as_str(),
            ));
            writer.add_document(tv_doc).map_err(|e| {
                Dok3Error::Index(format!("failed to add document '{}': {e}", doc.id))
            })?;
        }
        if let Ok(mut guard) = self.embeddings.write() {
            guard.insert(doc.id.as_str().to_string(), vec);
        }
        Ok(())
    }

    /// Queues deletion of `document_id`. Takes effect after [`Self::commit_and_reload`].
    pub fn delete_document(&self, document_id: &DocumentId) -> Result<(), Dok3Error> {
        if document_id.as_str().trim().is_empty() {
            return Err(Dok3Error::InvalidInput(
                "document_id must not be empty".to_string(),
            ));
        }
        {
            let writer = self
                .writer
                .lock()
                .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
            writer.delete_term(Term::from_field_text(
                self.fields.document_id,
                document_id.as_str(),
            ));
        }
        if let Ok(mut guard) = self.embeddings.write() {
            guard.remove(document_id.as_str());
        }
        Ok(())
    }

    /// Commits pending writer changes, reloads the reader, and advances snapshot epoch atomically.
    pub fn commit_and_reload(
        &self,
        applied_sequence: Option<Sequence>,
    ) -> Result<SearchSnapshotMeta, Dok3Error> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
        writer
            .commit()
            .map_err(|e| Dok3Error::Index(format!("failed to commit index: {e}")))?;
        self.publish_reload_locked(&writer, applied_sequence)
    }

    /// Reloads the reader under the writer/snapshot barrier so reader and snapshot epoch always match.
    pub fn reload(&self) -> Result<SearchSnapshotMeta, Dok3Error> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| Dok3Error::Internal("index writer mutex poisoned".to_string()))?;
        self.publish_reload_locked(&writer, None)
    }

    fn publish_reload_locked(
        &self,
        _writer: &std::sync::MutexGuard<'_, IndexWriter<QueuedDocument>>,
        applied_sequence: Option<Sequence>,
    ) -> Result<SearchSnapshotMeta, Dok3Error> {
        let mut snap = self
            .snapshot
            .write()
            .map_err(|_| Dok3Error::Internal("snapshot lock poisoned".to_string()))?;
        self.reader
            .reload()
            .map_err(|e| Dok3Error::Index(format!("failed to reload index reader: {e}")))?;

        snap.epoch += 1;
        if let Some(seq) = applied_sequence
            && seq > snap.applied_change_sequence
        {
            snap.applied_change_sequence = seq;
        }
        snap.reader_state = ReaderState::Ready;
        Ok(snap.clone())
    }

    /// Returns the number of committed live documents visible to the current reader.
    #[must_use]
    pub fn doc_count(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    fn build_base_clauses(
        &self,
        effective_scopes: &[AclScope],
        req: &SearchRequest,
        include_text_query: bool,
        allow_fuzzy: bool,
    ) -> (Vec<QueryClause>, Option<Box<dyn Query>>) {
        let mut clauses: Vec<QueryClause> = Vec::new();

        let scope_queries: Vec<Box<dyn Query>> = effective_scopes
            .iter()
            .map(|scope| {
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.acl_scope, &scope.to_string()),
                    IndexRecordOption::Basic,
                )) as Box<dyn Query>
            })
            .collect();
        clauses.push((Occur::Must, Box::new(BooleanQuery::union(scope_queries))));

        if let Some(lang) = req
            .filters
            .language
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.language, &lang.to_lowercase()),
                    IndexRecordOption::Basic,
                )),
            ));
        }

        if let Some(source_id) = req
            .filters
            .source_id
            .as_ref()
            .filter(|s| !s.as_str().trim().is_empty())
        {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.source_id, source_id.as_str()),
                    IndexRecordOption::Basic,
                )),
            ));
        }

        for tag in &req.filters.tags {
            let clean = tag.trim().to_lowercase();
            if !clean.is_empty() {
                clauses.push((
                    Occur::Must,
                    Box::new(TermQuery::new(
                        Term::from_field_text(self.fields.tag_exact, &clean),
                        IndexRecordOption::Basic,
                    )),
                ));
            }
        }

        if req.search_mode == SearchMode::Ident {
            let whole = req.query.trim();
            let query: Box<dyn Query> =
                if !whole.is_empty() && whole.len() <= 128 && whole.chars().all(is_identifier_char)
                {
                    Box::new(TermQuery::new(
                        Term::from_field_text(
                            self.fields.identifier_exact,
                            &whole.to_ascii_lowercase(),
                        ),
                        IndexRecordOption::Basic,
                    ))
                } else {
                    Box::new(EmptyQuery)
                };
            clauses.push((Occur::Must, query));
            return (clauses, None);
        }

        let ops = dok3_domain::parse_query_operators(req.query.trim());
        let mut has_operator = false;

        for term_raw in ops.path_terms.iter().chain(ops.ext_terms.iter()) {
            let analyzed = analyze_text(
                term_raw,
                AnalyzeOptions {
                    split_identifiers: true,
                    char_ngrams: false,
                },
            );
            for t in analyzed.terms {
                has_operator = true;
                clauses.push((
                    Occur::Must,
                    Box::new(TermQuery::new(
                        Term::from_field_text(self.fields.path_text, &t),
                        IndexRecordOption::WithFreqs,
                    )),
                ));
            }
        }

        for sym_raw in &ops.symbol_terms {
            let analyzed = analyze_text(
                sym_raw,
                AnalyzeOptions {
                    split_identifiers: true,
                    char_ngrams: false,
                },
            );
            for t in analyzed.terms {
                has_operator = true;
                clauses.push((
                    Occur::Must,
                    Box::new(TermQuery::new(
                        Term::from_field_text(self.fields.symbols, &t),
                        IndexRecordOption::WithFreqs,
                    )),
                ));
            }
        }

        for phrase in &ops.phrases {
            has_operator = true;
            clauses.push((Occur::Must, self.build_phrase_query(phrase)));
        }

        if !include_text_query || ops.free_query.is_empty() {
            if !has_operator {
                clauses.push((Occur::Must, Box::new(AllQuery)));
            }
            return (clauses, None);
        }

        // A sentence first finds the documents with a good part of its words. Only when
        // there are none, all words are required, with typos allowed.
        if req.fuzzy
            && !allow_fuzzy
            && let Some(query) = self.build_sentence_query(&ops.free_query)
        {
            clauses.push((Occur::Must, query));
            return (clauses, None);
        }

        let (combined_q, snippet_q) = self.build_text_query(&ops.free_query, allow_fuzzy);
        clauses.push((Occur::Must, combined_q));
        (clauses, Some(snippet_q))
    }

    fn build_text_query(&self, raw_query: &str, fuzzy: bool) -> (Box<dyn Query>, Box<dyn Query>) {
        if is_chosung_query(raw_query) {
            let chosung_tokens: Vec<Box<dyn Query>> = raw_query
                .split_whitespace()
                .filter(|t| !t.is_empty())
                .map(|t| {
                    Box::new(BoostQuery::new(
                        Box::new(TermQuery::new(
                            Term::from_field_text(self.fields.title_chosung, t),
                            IndexRecordOption::WithFreqs,
                        )),
                        2.0,
                    )) as Box<dyn Query>
                })
                .collect();
            if !chosung_tokens.is_empty() {
                let q = BooleanQuery::intersection(chosung_tokens);
                return (Box::new(q.clone()), Box::new(q));
            }
        }

        let whole = analyze_text(
            raw_query,
            AnalyzeOptions {
                split_identifiers: false,
                char_ngrams: true,
            },
        );
        if whole.terms.is_empty() {
            return (Box::new(EmptyQuery), Box::new(EmptyQuery));
        }

        let mut seen = HashSet::new();
        let words = word_spans(raw_query)
            .filter(|&(_, _, word)| seen.insert(word))
            .map(|(_, _, word)| self.build_word_query(word, fuzzy, self.term_weights()))
            .collect();
        let snippet = BooleanQuery::intersection(words);
        let mut alternatives = vec![Box::new(snippet.clone()) as Box<dyn Query>];

        // A word too short to emit a gram must still match as a whole term.
        if !whole.char_ngrams.is_empty() && whole.terms.iter().all(|word| word.chars().count() >= 2)
        {
            let mut seen = HashSet::new();
            let grams = whole
                .char_ngrams
                .iter()
                .filter(|gram| seen.insert(*gram))
                .map(|gram| {
                    Box::new(TermQuery::new(
                        Term::from_field_text(self.fields.body_ngram, gram),
                        IndexRecordOption::Basic,
                    )) as Box<dyn Query>
                })
                .collect();
            alternatives.push(Box::new(BoostQuery::new(
                Box::new(BooleanQuery::intersection(grams)),
                0.35,
            )));
        }
        (
            Box::new(BooleanQuery::union(alternatives)),
            Box::new(snippet),
        )
    }

    /// Matches documents with a good part of the words of a sentence. `None` for a query
    /// with fewer than two words that mean something, unless that word is mistyped.
    fn build_sentence_query(&self, raw_query: &str) -> Option<Box<dyn Query>> {
        if is_chosung_query(raw_query) {
            return None;
        }
        let weights = self.sentence_weights();
        let searcher = self.reader.searcher();
        let documents = searcher.num_docs() as f32;
        let mut seen = HashSet::new();
        let mut words: Vec<(Box<dyn Query>, f32)> = Vec::new();
        let mut optional: Vec<Box<dyn Query>> = Vec::new();
        let mut mistyped = false;
        for (_, _, word) in word_spans(raw_query) {
            let lower = word.to_lowercase();
            if !seen.insert(lower.clone()) {
                continue;
            }
            if is_english_phrasing(&lower) {
                let query = Self::build_weighted_query(&lower, weights);
                optional.push(Box::new(BoostQuery::new(query, PHRASING_BOOST)));
                continue;
            }
            let mut alternatives = vec![self.build_word_query(word, false, weights)];
            let mut frequency = self.word_frequency(&searcher, word);
            for form in english_forms(&lower) {
                let count = self.term_frequency(&searcher, &form);
                if count > 0 {
                    frequency += count;
                    let query = Self::build_weighted_query(&form, weights);
                    alternatives.push(Box::new(BoostQuery::new(query, FORM_BOOST)));
                }
            }
            if frequency == 0 && expand_synonyms(&lower).is_empty() {
                let similar = self.build_similar_query(&searcher, &lower, weights);
                mistyped = similar.is_some();
                alternatives.extend(similar);
            }
            // Rare words weigh more.
            let frequency = (frequency as f32).min(documents);
            let weight = (1.0 + (documents - frequency + 0.5) / (frequency + 0.5)).ln();
            words.push((Box::new(BooleanQuery::union(alternatives)), weight));
        }
        if words.len() < 2 && !mistyped {
            return None;
        }
        Some(Box::new(AnyWordsQuery::new(words, optional)))
    }

    /// About how many documents contain `word`, as it is or by its parts.
    fn word_frequency(&self, searcher: &Searcher, word: &str) -> u64 {
        let analyzed = analyze_text(
            word,
            AnalyzeOptions {
                split_identifiers: true,
                char_ngrams: false,
            },
        );
        let mut counts = analyzed
            .terms
            .iter()
            .map(|term| self.term_frequency(searcher, term));
        let whole = counts.next().unwrap_or(0);
        whole + counts.min().unwrap_or(0)
    }

    fn term_frequency(&self, searcher: &Searcher, term: &str) -> u64 {
        [self.fields.body, self.fields.title, self.fields.symbols]
            .into_iter()
            .map(|field| {
                searcher
                    .doc_freq(&Term::from_field_text(field, term))
                    .unwrap_or(0)
            })
            .max()
            .unwrap_or(0)
    }

    /// Matches the words that a word unknown to the index may have been meant to be.
    fn build_similar_query(
        &self,
        searcher: &Searcher,
        word: &str,
        weights: FieldWeights,
    ) -> Option<Box<dyn Query>> {
        let fields = [self.fields.title, self.fields.symbols, self.fields.body];
        // Without the words of a broken segment, the search itself reports the error.
        let terms = similar_terms(searcher, &fields, word).unwrap_or_default();
        let matches: Vec<_> = terms
            .iter()
            .map(|(term, distance)| {
                let query = Self::build_weighted_query(term, weights);
                let boost = if *distance > 1 { FAR_BOOST } else { 1.0 };
                Box::new(BoostQuery::new(query, boost)) as Box<dyn Query>
            })
            .collect();
        (!matches.is_empty()).then(|| Box::new(BooleanQuery::union(matches)) as Box<dyn Query>)
    }

    /// Matches one word: as it is, its synonyms, or all of its parts.
    fn build_word_query(&self, word: &str, fuzzy: bool, weights: FieldWeights) -> Box<dyn Query> {
        let term_query = |term: &str| Self::build_weighted_query(term, weights);
        let analyzed = analyze_text(
            word,
            AnalyzeOptions {
                split_identifiers: true,
                char_ngrams: false,
            },
        );
        let mut terms = analyzed.terms.iter();
        let first_term = terms.next().expect("nonempty analyzed word");
        let exact = term_query(first_term);
        let mut word_alts = vec![exact];

        for syn in expand_synonyms(first_term) {
            word_alts.push(Box::new(BoostQuery::new(term_query(&syn), 0.45)));
        }
        if fuzzy && first_term.chars().count() >= 4 {
            word_alts.push(Box::new(BoostQuery::new(
                Box::new(FuzzyTermQuery::new_prefix(
                    Term::from_field_text(self.fields.title, first_term),
                    1,
                    true,
                )),
                0.35,
            )));
            word_alts.push(Box::new(BoostQuery::new(
                Box::new(FuzzyTermQuery::new_prefix(
                    Term::from_field_text(self.fields.body, first_term),
                    1,
                    true,
                )),
                0.25,
            )));
        }

        // A particle-stripped compound stem (e.g. 설계검토및보완결과 from
        // 설계검토및보완결과를) may never appear as a document token when
        // the text is spaced; its segmented parts are required instead.
        let rest: Vec<&String> = terms.collect();
        let components: Vec<_> = rest
            .iter()
            .enumerate()
            .filter(|(i, term)| {
                !(*i == 0
                    && rest.len() >= 3
                    && term.chars().count() >= 4
                    && word.to_lowercase().starts_with(term.as_str())
                    && rest.len() > 1)
            })
            .map(|(_, term)| term_query(term))
            .collect();
        if !components.is_empty() {
            word_alts.push(Box::new(BoostQuery::new(
                Box::new(BooleanQuery::intersection(components)),
                0.6,
            )));
        }
        if word_alts.len() == 1 {
            word_alts.pop().expect("single alt")
        } else {
            Box::new(BooleanQuery::union(word_alts)) as Box<dyn Query>
        }
    }

    /// Matches documents with the words of `phrase` in a row in one field. Case and
    /// punctuation between the words do not count. Korean particles are written onto the
    /// word, so a phrase that ends in Hangul may continue: "연결 풀" matches "연결 풀을".
    fn build_phrase_query(&self, phrase: &str) -> Box<dyn Query> {
        let words: Vec<String> = word_spans(phrase)
            .filter_map(|(_, _, word)| {
                let analyzed = analyze_text(
                    word,
                    AnalyzeOptions {
                        split_identifiers: true,
                        char_ngrams: false,
                    },
                );
                analyzed.terms.into_iter().next()
            })
            .collect();
        match words.as_slice() {
            [] => return Box::new(EmptyQuery),
            [word] => return self.build_term_query(word),
            _ => {}
        }
        let open_end = words
            .last()
            .and_then(|word| word.chars().next_back())
            .is_some_and(|ch| ('가'..='힣').contains(&ch));
        let fields = [
            (self.fields.symbols, 3.5),
            (self.fields.title, 3.0),
            (self.fields.summary, 1.5),
            (self.fields.body, 1.0),
        ];
        let matches = fields
            .into_iter()
            .map(|(field, boost)| {
                let terms = words
                    .iter()
                    .enumerate()
                    .map(|(i, word)| (i * WORD_STRIDE, Term::from_field_text(field, word)))
                    .collect();
                let query: Box<dyn Query> = if open_end {
                    let mut query = PhrasePrefixQuery::new_with_offset(terms);
                    query.set_max_expansions(MAX_PHRASE_ENDINGS);
                    Box::new(query)
                } else {
                    Box::new(PhraseQuery::new_with_offset(terms))
                };
                Box::new(BoostQuery::new(query, boost)) as Box<dyn Query>
            })
            .collect();
        Box::new(BooleanQuery::union(matches))
    }

    /// Field weights of a sentence. Its words are common, so a title with one of them
    /// says less than a text with most of them.
    fn sentence_weights(&self) -> FieldWeights {
        [
            (self.fields.symbols, 3.0),
            (self.fields.title, 4.0),
            (self.fields.path_text, 2.0),
            (self.fields.tags_text, 2.5),
            (self.fields.summary, 1.5),
            (self.fields.body, 6.0),
        ]
    }

    fn term_weights(&self) -> FieldWeights {
        [
            (self.fields.symbols, 3.5),
            (self.fields.title, 3.0),
            (self.fields.path_text, 2.5),
            (self.fields.tags_text, 2.0),
            (self.fields.summary, 1.5),
            (self.fields.body, 1.0),
        ]
    }

    fn build_term_query(&self, term: &str) -> Box<dyn Query> {
        Self::build_weighted_query(term, self.term_weights())
    }

    fn build_weighted_query(term: &str, weights: FieldWeights) -> Box<dyn Query> {
        let matches = weights
            .into_iter()
            .map(|(field, boost)| {
                Box::new(BoostQuery::new(
                    Box::new(TermQuery::new(
                        Term::from_field_text(field, term),
                        IndexRecordOption::WithFreqs,
                    )),
                    boost,
                )) as Box<dyn Query>
            })
            .collect();
        Box::new(BooleanQuery::union(matches))
    }

    /// Runs the text query once: counts the matches by category and topic, and finds the
    /// best `top` documents under the active filters.
    fn evaluate(
        &self,
        searcher: &Searcher,
        base_clauses: Vec<QueryClause>,
        category: Option<&str>,
        topic: Option<&str>,
        top: usize,
    ) -> Result<Evaluated, Dok3Error> {
        let fail = |e: tantivy::TantivyError| Dok3Error::Index(format!("search failed: {e}"));
        let narrow = |matches: &Matches, field: Field, value: &str| {
            matches
                .with_term(searcher, &Term::from_field_text(field, value))
                .map_err(fail)
        };
        let filters: Vec<Term> = [(self.fields.category, category), (self.fields.topic, topic)]
            .into_iter()
            .filter_map(|(field, value)| Some(Term::from_field_text(field, value?)))
            .collect();
        let base_query = BooleanQuery::new(clone_clauses(&base_clauses));
        let collect_top = || TopDocs::with_limit(top.max(1)).order_by_score();

        let (base, mut top_docs) = if top > 0 && filters.is_empty() {
            searcher
                .search(&base_query, &(MatchCollector, collect_top()))
                .map_err(fail)?
        } else {
            (
                Matches::find(searcher, &base_query).map_err(fail)?,
                Vec::new(),
            )
        };
        let category_counts = DEFAULT_CATEGORIES
            .iter()
            .map(|&(id, label)| {
                Ok(CategoryCount {
                    id: id.to_string(),
                    label: label.to_string(),
                    count: narrow(&base, self.fields.category, id)?.len(),
                })
            })
            .collect::<Result<_, Dok3Error>>()?;
        let total_unfiltered = base.len();
        let in_category = match category {
            Some(category) => narrow(&base, self.fields.category, category)?,
            None => base,
        };
        let topic_counts = if category == Some("guide") || topic.is_some() {
            DEFAULT_TOPICS
                .iter()
                .map(|&(id, label)| {
                    Ok(TopicCount {
                        id: id.to_string(),
                        label: label.to_string(),
                        count: narrow(&in_category, self.fields.topic, id)?.len(),
                    })
                })
                .collect::<Result<_, Dok3Error>>()?
        } else {
            Vec::new()
        };
        let total = match topic {
            Some(topic) => narrow(&in_category, self.fields.topic, topic)?.len(),
            None => in_category.len(),
        };

        let mut clauses = base_clauses;
        for term in &filters {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(term.clone(), IndexRecordOption::Basic)),
            ));
        }
        let query = BooleanQuery::new(clauses);
        if top > 0 && total > 0 && !filters.is_empty() {
            top_docs = searcher.search(&query, &collect_top()).map_err(fail)?;
        }
        Ok(Evaluated {
            query,
            total_unfiltered,
            category_counts,
            topic_counts,
            total,
            top_docs,
        })
    }

    fn load_hits(
        &self,
        searcher: &Searcher,
        top_docs: Vec<(f32, tantivy::DocAddress)>,
        query: &str,
        include_snippets: bool,
        snippet_terms: &[String],
    ) -> Result<Vec<SearchHit>, Dok3Error> {
        let mut hits = Vec::with_capacity(top_docs.len());
        for (score, addr) in top_docs {
            let doc: TantivyDocument = searcher
                .doc(addr)
                .map_err(|e| Dok3Error::Index(format!("failed to load stored doc: {e}")))?;

            let payload_raw = read_stored_str(&doc, self.fields.hit_payload);
            let mut meta: StoredHitMeta = serde_json::from_str(payload_raw)
                .map_err(|e| Dok3Error::Index(format!("invalid stored hit payload: {e}")))?;
            meta.restore_sections(read_stored_str(&doc, self.fields.body));
            let acl_scope = AclScope::from_str(read_stored_str(&doc, self.fields.acl_scope))?;

            let matched_id = if meta.sections.is_empty() {
                meta.matched_section_id.clone()
            } else {
                let candidates: Vec<SectionCandidate<'_>> = meta
                    .sections
                    .iter()
                    .map(|s| SectionCandidate {
                        section_id: &s.section_id,
                        heading: &s.heading,
                        body: &s.body,
                    })
                    .collect();
                select_matched_section_id(query, &candidates)
                    .map(str::to_string)
                    .or_else(|| meta.matched_section_id.clone())
            };

            let matched_section = matched_id
                .as_deref()
                .and_then(|sid| meta.sections.iter().find(|s| s.section_id == sid));
            let matched_section_heading = matched_section
                .filter(|s| s.section_id != "body" && s.section_id != "preamble")
                .map(|s| s.heading.clone());
            let matched_line_start =
                matched_section.and_then(|s| (s.line_start > 0).then_some(s.line_start));
            let matched_section_body = matched_section
                .map(|s| s.body.trim())
                .filter(|b| !b.is_empty());

            let preserve_lines = meta.sample_path.as_deref().is_some_and(|p| {
                let lower = p.to_ascii_lowercase();
                [
                    ".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs", ".rs", ".go",
                    ".py", ".java", ".sql", ".jsp",
                ]
                .iter()
                .any(|ext| lower.ends_with(ext))
            });

            let snippet = if include_snippets {
                let body_str = read_stored_str(&doc, self.fields.body);
                extract_fast_snippet(
                    matched_section_body,
                    body_str,
                    &snippet_source(read_stored_str(&doc, self.fields.summary), body_str),
                    snippet_terms,
                    280,
                    preserve_lines,
                )
            } else {
                String::new()
            };

            hits.push(SearchHit {
                document_id: read_stored_str(&doc, self.fields.document_id).into(),
                revision_id: read_stored_str(&doc, self.fields.revision_id).into(),
                title: read_stored_str(&doc, self.fields.title).to_string(),
                summary: read_stored_str(&doc, self.fields.summary).to_string(),
                snippet,
                category: read_stored_str(&doc, self.fields.category).to_string(),
                topic: meta.topic,
                source: meta.source,
                tag: meta.tag,
                tags: meta.tags,
                date: meta.date,
                sample_path: meta.sample_path,
                acl_scope,
                has_paired_formats: false,
                matched_section_id: matched_id.map(SectionId::new),
                matched_section_heading,
                matched_line_start,
                score,
            });
        }
        Ok(hits)
    }
}

impl SearchPort for TantivyIndex {
    fn search(
        &self,
        principal: &Principal,
        req: &SearchRequest,
    ) -> Result<SearchResponse, Dok3Error> {
        let req = req.clone().normalized();
        let query_trimmed = req.query.trim().to_string();
        let effective_scopes = principal.effective_scopes(req.requested_scope.as_ref());

        if effective_scopes.is_empty() {
            return Ok(empty_response(query_trimmed, &req, self.snapshot()));
        }

        let (searcher, snapshot) = {
            let snap_guard = self
                .snapshot
                .read()
                .map_err(|_| Dok3Error::Internal("snapshot lock poisoned".to_string()))?;
            (self.reader.searcher(), snap_guard.clone())
        };
        let active_category = req
            .filters
            .category
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty());
        let active_topic = req
            .filters
            .topic
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_lowercase);

        let date_from = req
            .filters
            .date_from
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty());
        let date_to = req
            .filters
            .date_to
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty());
        let has_date_filter = date_from.is_some() || date_to.is_some();
        let needs_post_process = has_date_filter
            || req.sort != SearchSort::Relevance
            || req.search_mode != SearchMode::Keyword;

        let limit = req.limit;
        // Pages further back are fetched on their own once the number of pages is known.
        let wanted = req.page.saturating_mul(limit);
        let top = if needs_post_process || wanted > MAX_COUNTED_TOP {
            0
        } else {
            wanted
        };
        let evaluate = |allow_typos: bool| {
            let (clauses, _) = self.build_base_clauses(&effective_scopes, &req, true, allow_typos);
            self.evaluate(
                &searcher,
                clauses,
                active_category,
                active_topic.as_deref(),
                top,
            )
        };
        let mut found = evaluate(false)?;
        // Typos are allowed only when nothing else matches.
        if req.fuzzy && !query_trimmed.is_empty() && found.total == 0 {
            found = evaluate(true)?;
        }
        let Evaluated {
            query: visible_query,
            total_unfiltered: total_unfiltered_hits,
            category_counts,
            topic_counts,
            total: visible_total,
            mut top_docs,
        } = found;

        // Sections and snippets are picked by the text itself, phrases first.
        let phrases = dok3_domain::parse_query_operators(&query_trimmed).phrases;
        let shown_query = if phrases.is_empty() {
            query_trimmed.clone()
        } else {
            query_trimmed.replace('"', "")
        };
        let snippet_terms = if req.include_snippets && !query_trimmed.is_empty() {
            let mut terms: Vec<String> = phrases.iter().map(|p| p.to_lowercase()).collect();
            terms.extend(precompute_snippet_terms(&shown_query));
            terms
        } else {
            Vec::new()
        };

        let (total_hits, total_pages, page, hits, tag_facets, source_facets) =
            if !needs_post_process {
                let total_hits = visible_total;
                let total_pages = if total_hits == 0 {
                    0
                } else {
                    total_hits.div_ceil(limit)
                };
                let page = if total_pages == 0 {
                    1
                } else {
                    req.page.clamp(1, total_pages)
                };
                let offset = (page - 1) * limit;
                let top_docs = if top > 0 {
                    top_docs.truncate(offset + limit);
                    top_docs.split_off(offset.min(top_docs.len()))
                } else if total_hits == 0 {
                    Vec::new()
                } else {
                    searcher
                        .search(
                            &visible_query,
                            &TopDocs::with_limit(limit)
                                .and_offset(offset)
                                .order_by_score(),
                        )
                        .map_err(|e| Dok3Error::Index(format!("top-docs search failed: {e}")))?
                };
                let hits = self.load_hits(
                    &searcher,
                    top_docs,
                    &shown_query,
                    req.include_snippets,
                    &snippet_terms,
                )?;
                let (tag_facets, source_facets) = compute_facets(&hits);
                (
                    total_hits,
                    total_pages,
                    page,
                    hits,
                    tag_facets,
                    source_facets,
                )
            } else {
                let candidate_docs = if req.search_mode == SearchMode::Keyword
                    || req.search_mode == SearchMode::Ident
                    || query_trimmed.is_empty()
                {
                    searcher
                        .search(&visible_query, &TopDocs::with_limit(2000).order_by_score())
                        .map_err(|e| Dok3Error::Index(format!("candidate search failed: {e}")))?
                } else {
                    self.collect_hybrid_or_semantic_candidates(
                        &searcher,
                        &effective_scopes,
                        &req,
                        &visible_query,
                        &query_trimmed,
                    )?
                };

                let mut all_hits = self.load_hits(
                    &searcher,
                    candidate_docs,
                    &shown_query,
                    req.include_snippets,
                    &snippet_terms,
                )?;

                if has_date_filter {
                    all_hits
                        .retain(|hit| match_date_range(hit.date.as_deref(), date_from, date_to));
                }
                sort_hits(&mut all_hits, req.sort);

                let (tag_facets, source_facets) = compute_facets(&all_hits);
                let total_hits = all_hits.len();
                let total_pages = if total_hits == 0 {
                    0
                } else {
                    total_hits.div_ceil(limit)
                };
                let page = if total_pages == 0 {
                    1
                } else {
                    req.page.clamp(1, total_pages)
                };
                let start = (page - 1) * limit;
                let end = start.saturating_add(limit).min(total_hits);
                let page_hits = all_hits[start..end].to_vec();
                (
                    total_hits,
                    total_pages,
                    page,
                    page_hits,
                    tag_facets,
                    source_facets,
                )
            };

        let related_searches = collect_related_tags(&query_trimmed, &hits);

        Ok(SearchResponse {
            query: query_trimmed,
            page,
            limit,
            total_hits,
            total_pages,
            total_unfiltered_hits,
            category_counts,
            topic_counts,
            tag_facets,
            source_facets,
            related_searches,
            hits,
            snapshot,
        })
    }

    fn snapshot(&self) -> SearchSnapshotMeta {
        self.snapshot
            .read()
            .map(|s| s.clone())
            .unwrap_or_else(|_| SearchSnapshotMeta {
                generation_id: GenerationId::new("unknown"),
                epoch: 0,
                schema_version: SCHEMA_VERSION,
                acl_policy_version: 1,
                applied_change_sequence: Sequence::new(0),
                reader_state: ReaderState::Degraded,
            })
    }

    /// Batch exact-path lookup (`POST /api/v1/files`), the counterpart of the
    /// legacy code-search engine's `/api/files` and Elasticsearch `_mget`.
    ///
    /// Paths are matched against the unanalyzed `path_exact` field, so the
    /// caller's relative path must equal the indexed `sample_path` exactly. The
    /// lookup is ACL-scoped and unordered: every match up to the cap is returned,
    /// and unmatched keys are reported in `unmatched`.
    fn lookup_files(
        &self,
        principal: &Principal,
        req: &FileBatchRequest,
    ) -> Result<FileBatchResult, Dok3Error> {
        let req = req.clone().normalized();
        let mut result = FileBatchResult::default();
        if req.is_empty() {
            return Ok(result);
        }

        let effective_scopes = principal.effective_scopes(None);
        if effective_scopes.is_empty() {
            result.unmatched = req
                .paths
                .iter()
                .chain(req.svcids.iter())
                .chain(req.names.iter())
                .cloned()
                .collect();
            return Ok(result);
        }

        let cap = req.limit.unwrap_or(10_000);
        let (searcher, _) = {
            let snap_guard = self
                .snapshot
                .read()
                .map_err(|_| Dok3Error::Internal("snapshot lock poisoned".to_string()))?;
            (self.reader.searcher(), snap_guard.clone())
        };

        // ACL scope restriction: only docs visible to the caller.
        let scope_queries: Vec<Box<dyn Query>> = effective_scopes
            .iter()
            .map(|scope| {
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.acl_scope, &scope.to_string()),
                    IndexRecordOption::Basic,
                )) as Box<dyn Query>
            })
            .collect();

        // Optional source filter (`source` / `source_id`).
        let source_key = req
            .source_id
            .as_ref()
            .map(|s| s.as_str().to_string())
            .or_else(|| req.source.clone());

        let mut lookup_clauses: Vec<(Occur, Box<dyn Query>)> =
            vec![(Occur::Must, Box::new(BooleanQuery::union(scope_queries)))];
        if let Some(src) = source_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            lookup_clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.source_id, src),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        let query_terms = BooleanQuery::new(lookup_clauses);

        // Collect all visible docs (bounded) and match keys exactly.
        let all = searcher
            .search(
                &query_terms,
                &TopDocs::with_limit(cap.saturating_mul(4).clamp(1, 50_000)).order_by_score(),
            )
            .map_err(|e| Dok3Error::Index(format!("file lookup search failed: {e}")))?;

        use std::collections::HashSet;
        let want_paths: HashSet<&str> = req.paths.iter().map(String::as_str).collect();
        let want_svcids: HashSet<&str> = req.svcids.iter().map(String::as_str).collect();
        let want_names: HashSet<&str> = req.names.iter().map(String::as_str).collect();
        let mut matched_paths: HashSet<String> = HashSet::new();
        let mut matched_svcids: HashSet<String> = HashSet::new();
        let mut matched_names: HashSet<String> = HashSet::new();

        for (_score, addr) in all {
            if result.files.len() >= cap {
                break;
            }
            let doc: TantivyDocument = searcher
                .doc(addr)
                .map_err(|e| Dok3Error::Index(format!("failed to load stored doc: {e}")))?;
            let path = read_stored_str(&doc, self.fields.path_exact).to_string();
            let name = path.rsplit('/').next().unwrap_or(path.as_str()).to_string();
            let svcid = svcid_of(&name);

            let path_hit = !path.is_empty() && want_paths.contains(path.as_str());
            let svcid_hit = svcid.as_deref().is_some_and(|s| want_svcids.contains(s));
            let name_hit = want_names.contains(name.as_str());
            if !(path_hit || svcid_hit || name_hit) {
                continue;
            }

            if path_hit {
                matched_paths.insert(path.clone());
            }
            if let Some(s) = svcid.clone()
                && want_svcids.contains(s.as_str())
            {
                matched_svcids.insert(s);
            }
            if name_hit {
                matched_names.insert(name.clone());
            }

            let body = if req.include_body {
                read_stored_str(&doc, self.fields.body).to_string()
            } else {
                String::new()
            };
            result.files.push(FileLookupEntry {
                source: read_stored_str(&doc, self.fields.source_id).to_string(),
                source_id: SourceId::new(read_stored_str(&doc, self.fields.source_id)),
                path: path.clone(),
                name,
                svcid,
                body,
            });
        }

        for p in &req.paths {
            if !matched_paths.contains(p) {
                result.unmatched.push(p.clone());
            }
        }
        for s in &req.svcids {
            if !matched_svcids.contains(s) {
                result.unmatched.push(s.clone());
            }
        }
        for n in &req.names {
            if !matched_names.contains(n) {
                result.unmatched.push(n.clone());
            }
        }

        Ok(result)
    }
}

fn reconcile_fields(schema: &Schema, fallback: IndexFields) -> Result<IndexFields, Dok3Error> {
    let field = |name: &str| {
        schema
            .get_field(name)
            .map_err(|e| Dok3Error::Index(format!("schema missing field '{name}': {e}")))
    };
    let _ = fallback;
    Ok(IndexFields {
        document_id: field("document_id")?,
        revision_id: field("revision_id")?,
        source_id: field("source_id")?,
        acl_scope: field("acl_scope")?,
        category: field("category")?,
        topic: field("topic")?,
        language: field("language")?,
        tag_exact: field("tag_exact")?,
        title: field("title")?,
        title_chosung: field("title_chosung")?,
        summary: field("summary")?,
        tags_text: field("tags_text")?,
        symbols: field("symbols")?,
        identifier_exact: field("identifier_exact")?,
        path_text: field("path_text")?,
        path_exact: field("path_exact")?,
        body: field("body")?,
        body_ngram: field("body_ngram")?,
        hit_payload: field("hit_payload")?,
    })
}

impl TantivyIndex {
    fn collect_hybrid_or_semantic_candidates(
        &self,
        searcher: &Searcher,
        effective_scopes: &[AclScope],
        req: &SearchRequest,
        visible_query: &BooleanQuery,
        query_trimmed: &str,
    ) -> Result<Vec<(f32, tantivy::DocAddress)>, Dok3Error> {
        let q_vec = embed_text(query_trimmed);
        let (mut filter_only_clauses, _) =
            self.build_base_clauses(effective_scopes, req, false, false);
        if let Some(cat) = req
            .filters
            .category
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty())
        {
            filter_only_clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.category, cat),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        if let Some(topic) = req
            .filters
            .topic
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            filter_only_clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.topic, &topic.to_lowercase()),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        let filter_query = BooleanQuery::new(filter_only_clauses);
        let scope_docs = searcher
            .search(&filter_query, &TopDocs::with_limit(5000).order_by_score())
            .map_err(|e| Dok3Error::Index(format!("semantic scope search failed: {e}")))?;

        let emb_guard = self
            .embeddings
            .read()
            .map_err(|_| Dok3Error::Internal("embeddings lock poisoned".to_string()))?;

        let mut vec_scored: Vec<(f32, tantivy::DocAddress)> = Vec::new();
        for (_, addr) in scope_docs {
            if let Ok(doc) = searcher.doc::<TantivyDocument>(addr) {
                let doc_id = read_stored_str(&doc, self.fields.document_id);
                if let Some(doc_vec) = emb_guard.get(doc_id) {
                    let sim = cosine_similarity(&q_vec, doc_vec);
                    if sim > 0.05 {
                        vec_scored.push((sim, addr));
                    }
                }
            }
        }
        vec_scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

        if req.search_mode == SearchMode::Semantic {
            vec_scored.truncate(500);
            return Ok(vec_scored);
        }

        // Hybrid RRF: combine BM25 rank + cosine vector rank
        let bm25_docs = searcher
            .search(visible_query, &TopDocs::with_limit(500).order_by_score())
            .map_err(|e| Dok3Error::Index(format!("hybrid bm25 search failed: {e}")))?;

        let mut rrf_scores: HashMap<tantivy::DocAddress, f32> = HashMap::new();
        for (rank, (_, addr)) in bm25_docs.into_iter().enumerate() {
            *rrf_scores.entry(addr).or_insert(0.0) += 1.0 / (60.0 + rank as f32 + 1.0);
        }
        for (rank, (_, addr)) in vec_scored.into_iter().take(200).enumerate() {
            *rrf_scores.entry(addr).or_insert(0.0) += 0.8 / (60.0 + rank as f32 + 1.0);
        }

        let mut merged: Vec<(f32, tantivy::DocAddress)> =
            rrf_scores.into_iter().map(|(addr, s)| (s, addr)).collect();
        merged.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        Ok(merged)
    }
}

fn load_embeddings_from_reader(
    reader: &IndexReader,
    fields: &IndexFields,
) -> HashMap<String, [f32; EMBEDDING_DIM]> {
    let searcher = reader.searcher();
    let mut map = HashMap::new();
    let Ok(all_docs) = searcher.search(&AllQuery, &TopDocs::with_limit(20_000).order_by_score())
    else {
        return map;
    };
    for (_, addr) in all_docs {
        if let Ok(doc) = searcher.doc::<TantivyDocument>(addr) {
            let doc_id = read_stored_str(&doc, fields.document_id);
            if doc_id.is_empty() {
                continue;
            }
            let title = read_stored_str(&doc, fields.title);
            let summary = read_stored_str(&doc, fields.summary);
            let vec = embed_text(&format!("{title} {summary}"));
            map.insert(doc_id.to_string(), vec);
        }
    }
    map
}

fn match_date_range(date: Option<&str>, from: Option<&str>, to: Option<&str>) -> bool {
    let Some(d) = date.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    if let Some(f) = from
        && d < f
    {
        return false;
    }
    if let Some(t) = to
        && d > t
    {
        return false;
    }
    true
}

fn sort_hits(hits: &mut [SearchHit], sort: SearchSort) {
    match sort {
        SearchSort::Relevance => {}
        SearchSort::DateDesc => {
            hits.sort_by(|a, b| b.date.cmp(&a.date).then_with(|| a.title.cmp(&b.title)));
        }
        SearchSort::DateAsc => {
            hits.sort_by(|a, b| {
                let da = a.date.as_deref().unwrap_or("9999-99-99");
                let db = b.date.as_deref().unwrap_or("9999-99-99");
                da.cmp(db).then_with(|| a.title.cmp(&b.title))
            });
        }
        SearchSort::TitleAsc => {
            hits.sort_by_key(|a| a.title.to_lowercase());
        }
    }
}

fn compute_facets(hits: &[SearchHit]) -> (Vec<FacetCount>, Vec<FacetCount>) {
    let mut tag_counts: HashMap<String, usize> = HashMap::new();
    let mut source_counts: HashMap<String, usize> = HashMap::new();
    for hit in hits.iter().take(100) {
        if !hit.source.trim().is_empty() {
            *source_counts.entry(hit.source.clone()).or_insert(0) += 1;
        }
        for tag in &hit.tags {
            let t = tag.trim();
            if !t.is_empty() {
                *tag_counts.entry(t.to_string()).or_insert(0) += 1;
            }
        }
    }
    let to_sorted = |map: HashMap<String, usize>| -> Vec<FacetCount> {
        let mut items: Vec<FacetCount> = map
            .into_iter()
            .map(|(value, count)| FacetCount { value, count })
            .collect();
        items.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.value.cmp(&b.value)));
        items.truncate(10);
        items
    };
    (to_sorted(tag_counts), to_sorted(source_counts))
}

fn clone_clauses(clauses: &[(Occur, Box<dyn Query>)]) -> Vec<(Occur, Box<dyn Query>)> {
    clauses
        .iter()
        .map(|(occur, q)| (*occur, q.box_clone()))
        .collect()
}

fn collect_related_tags(query_trimmed: &str, hits: &[SearchHit]) -> Vec<String> {
    if query_trimmed.is_empty() || hits.is_empty() {
        return Vec::new();
    }
    let query_lower = query_trimmed.to_lowercase();
    let mut seen = HashSet::new();
    let mut related = Vec::new();
    for hit in hits {
        let tag = hit.tag.trim();
        if tag.is_empty() || query_lower.contains(&tag.to_lowercase()) {
            continue;
        }
        if seen.insert(tag.to_string()) {
            related.push(tag.to_string());
            if related.len() == 6 {
                break;
            }
        }
    }
    related
}

fn precompute_snippet_terms(query: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut terms = Vec::new();
    for (_, _, word) in word_spans(query) {
        let lower = word.to_lowercase();
        if !lower.is_empty() && seen.insert(lower.clone()) {
            terms.push(lower);
        }
    }
    let analyzed = analyze_text(
        query,
        AnalyzeOptions {
            split_identifiers: true,
            char_ngrams: false,
        },
    );
    for term in analyzed.terms {
        if !term.is_empty() && seen.insert(term.clone()) {
            terms.push(term);
        }
    }
    terms
}

fn find_term_byte_offset(text: &str, term: &str) -> Option<usize> {
    if term.is_empty() {
        return None;
    }
    if term.is_ascii() {
        let hay = text.as_bytes();
        let needle = term.as_bytes();
        hay.windows(needle.len())
            .position(|w| w.eq_ignore_ascii_case(needle))
            .filter(|&pos| text.is_char_boundary(pos))
    } else {
        let lower = text.to_lowercase();
        let lower_pos = lower.find(term)?;
        let char_idx = lower[..lower_pos].chars().count();
        text.char_indices().nth(char_idx).map(|(idx, _)| idx)
    }
}

fn extract_fast_snippet(
    matched_section_body: Option<&str>,
    body: &str,
    fallback_source: &str,
    terms: &[String],
    max_chars: usize,
    preserve_lines: bool,
) -> String {
    let format_out = |raw: &str| -> String {
        if preserve_lines {
            raw.lines()
                .map(str::trim_end)
                .filter(|l| !l.trim().is_empty())
                .take(3)
                .collect::<Vec<_>>()
                .join("\n")
                .chars()
                .take(max_chars)
                .collect()
        } else {
            raw.split_whitespace().collect::<Vec<_>>().join(" ")
        }
    };
    let candidates = [matched_section_body, Some(body)];
    for candidate in candidates.into_iter().flatten() {
        let trimmed = candidate.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(byte_pos) = terms.iter().find_map(|t| find_term_byte_offset(trimmed, t)) {
            let prefix_chars = trimmed[..byte_pos].chars().count();
            let start_char = prefix_chars.saturating_sub(64);
            let mut start_byte = trimmed
                .char_indices()
                .nth(start_char)
                .map_or(0, |(idx, _)| idx);
            if start_char > 0
                && let Some(ws) = trimmed[start_byte..byte_pos].find(char::is_whitespace)
            {
                let next = start_byte
                    + ws
                    + trimmed[start_byte + ws..]
                        .chars()
                        .next()
                        .map_or(0, char::len_utf8);
                if next < byte_pos {
                    start_byte = next;
                }
            }
            let snippet: String = trimmed[start_byte..].chars().take(max_chars).collect();
            return format_out(&snippet);
        }
    }
    let fallback: String = matched_section_body
        .unwrap_or(fallback_source)
        .chars()
        .take(max_chars)
        .collect();
    format_out(&fallback)
}

fn empty_response(
    query: String,
    req: &SearchRequest,
    snapshot: SearchSnapshotMeta,
) -> SearchResponse {
    let category_counts = DEFAULT_CATEGORIES
        .iter()
        .map(|&(id, label)| CategoryCount {
            id: id.to_string(),
            label: label.to_string(),
            count: 0,
        })
        .collect();
    SearchResponse {
        query,
        page: 1,
        limit: req.limit,
        total_hits: 0,
        total_pages: 0,
        total_unfiltered_hits: 0,
        category_counts,
        topic_counts: Vec::new(),
        tag_facets: Vec::new(),
        source_facets: Vec::new(),
        related_searches: Vec::new(),
        hits: Vec::new(),
        snapshot,
    }
}
