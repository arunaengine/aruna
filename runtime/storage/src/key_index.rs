//! Keeps one tantivy key index per range of a distributed bucket, in a directory per index
//! generation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// A raw key field serves exact deletes, key order and prefixes; a tokenized name field splits
// keys at path and name separators. Term queries find matches; the key fast field orders them.

use std::collections::{BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aruna_core::key_index::{IndexEffect, IndexError, IndexEvent, KeyChange, KeyPage, KeyQuery};
use aruna_core::keyspaces::prefix_upper_bound;
use aruna_core::structs::execution::table::PREFIX_CHARS;
use tantivy::directory::MmapDirectory;
use tantivy::query::{BooleanQuery, EnableScoring, Occur, Query, RangeQuery, TermQuery, Weight};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, STRING, Schema, TextFieldIndexing, TextOptions,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer, TokenStream};
use tantivy::{
    DocSet, Index, IndexReader, IndexWriter, ReloadPolicy, Searcher, TERMINATED, TantivyDocument,
    TantivyError, Term,
};
use thiserror::Error;
use tokio::sync::Semaphore;
use ulid::Ulid;

const KEY_FIELD: &str = "key";
const NAME_FIELD: &str = "name";
const SIZE_FIELD: &str = "size";
const VERSION_FIELD: &str = "version";
/// The key of a searchable version, so metadata queries walk only those keys.
const META_KEY_FIELD: &str = "meta_key";
/// The free text tokens of a searchable version, one indexed term each.
const META_FIELD: &str = "meta";
/// The `column=value` terms of a searchable version, one indexed term each.
const EXACT_FIELD: &str = "exact";
/// The analyzer of the name field: lowercase name parts of any length, as the default one of
/// tantivy drops the long ones.
const NAME_ANALYZER: &str = "name_parts";
/// Writer memory per batch; the smallest budget tantivy accepts for one thread.
const WRITER_BYTES: usize = 15_000_000;
/// Open indexes kept for queries and writes; a full cache drops the indexes without a writer.
const OPEN_INDEXES: usize = 256;
/// Writers kept open between batches, each with its writer memory; the oldest idle one goes.
const OPEN_WRITERS: usize = 8;
/// Index tasks that run at once on the blocking pool.
const INDEX_PERMITS: usize = 4;
/// Matches a page scans at most: a query whose rarest term has more walks the keys instead.
const MATCH_SCAN_LIMIT: u64 = 1_000_000;
/// Bitset memory the prefix range queries of one search may hold at once.
const RANGE_BYTES: usize = 16 << 20;

#[derive(Debug, Error)]
pub enum KeyIndexError {
    #[error(transparent)]
    Tantivy(#[from] tantivy::TantivyError),
    #[error(transparent)]
    Directory(#[from] tantivy::directory::error::OpenDirectoryError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("range index {0} does not exist")]
    Missing(PathBuf),
    #[error("range index task failed: {0}")]
    Task(String),
}

#[derive(Clone, Copy)]
struct Fields {
    key: Field,
    name: Field,
    size: Field,
    version: Field,
    meta_key: Field,
    meta: Field,
    exact: Field,
}

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder.add_text_field(KEY_FIELD, STRING | FAST | STORED);
    let names = TextFieldIndexing::default()
        .set_tokenizer(NAME_ANALYZER)
        .set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let names = TextOptions::default().set_indexing_options(names);
    builder.add_text_field(NAME_FIELD, names);
    builder.add_u64_field(SIZE_FIELD, STORED);
    builder.add_text_field(VERSION_FIELD, STORED);
    builder.add_text_field(META_KEY_FIELD, STRING);
    builder.add_text_field(META_FIELD, STRING);
    builder.add_text_field(EXACT_FIELD, STRING);
    builder.build()
}

fn fields(schema: &Schema) -> Result<Fields, KeyIndexError> {
    Ok(Fields {
        key: schema.get_field(KEY_FIELD)?,
        name: schema.get_field(NAME_FIELD)?,
        size: schema.get_field(SIZE_FIELD)?,
        version: schema.get_field(VERSION_FIELD)?,
        meta_key: schema.get_field(META_KEY_FIELD)?,
        meta: schema.get_field(META_FIELD)?,
        exact: schema.get_field(EXACT_FIELD)?,
    })
}

#[derive(Clone)]
struct OpenIndex {
    index: Index,
    reader: IndexReader,
    /// Kept between batches, so a batch neither opens a writer nor waits for merges.
    writer: Arc<Mutex<Option<IndexWriter>>>,
}

/// The directory below the metadata storage path that holds the range search indexes.
pub const RANGE_INDEX_DIR: &str = "range-indexes";

/// The range indexes of this node below one root directory:
/// `{root}/{set id}/{range id}/{generation}`.
pub struct RangeIndexes {
    root: PathBuf,
    open: Mutex<HashMap<PathBuf, OpenIndex>>,
    /// Shared by opens of existing directories; exclusive for directory creation and `prune`,
    /// so no open loads or creates files while a generation is removed.
    creating: RwLock<()>,
    /// Directories whose index holds a writer, the most recently used last.
    writers: Mutex<VecDeque<PathBuf>>,
    permits: Arc<Semaphore>,
    scan_limit: u64,
    range_bytes: usize,
}

impl std::fmt::Debug for RangeIndexes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RangeIndexes")
            .field("root", &self.root)
            .finish()
    }
}

impl RangeIndexes {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            open: Mutex::new(HashMap::new()),
            creating: RwLock::new(()),
            writers: Mutex::new(VecDeque::new()),
            permits: Arc::new(Semaphore::new(INDEX_PERMITS)),
            scan_limit: MATCH_SCAN_LIMIT,
            range_bytes: RANGE_BYTES,
        }
    }

    /// Indexes with a smaller match scan limit, so tests reach the key walk.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn with_scan(root: impl Into<PathBuf>, scan_limit: u64) -> Self {
        Self {
            scan_limit,
            ..Self::new(root)
        }
    }

    /// Indexes with another range query budget, so tests reach the prefix check.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn with_range_bytes(self, range_bytes: usize) -> Self {
        Self {
            range_bytes,
            ..self
        }
    }

    fn range_dir(&self, set_id: Ulid, range_id: Ulid) -> PathBuf {
        self.root
            .join(set_id.to_string())
            .join(range_id.to_string())
    }

    pub fn directory(&self, set_id: Ulid, range_id: Ulid, generation: u64) -> PathBuf {
        self.range_dir(set_id, range_id)
            .join(generation.to_string())
    }

    /// Carries out one index effect and answers with its event.
    pub async fn execute(self: &Arc<Self>, effect: IndexEffect) -> IndexEvent {
        let answer = match effect {
            IndexEffect::Apply {
                set_id,
                range_id,
                generation,
                changes,
            } => (self.apply(set_id, range_id, generation, changes).await)
                .map(|()| IndexEvent::Applied),
            IndexEffect::Search {
                set_id,
                range_id,
                generation,
                query,
            } => (self.search(set_id, range_id, generation, query).await)
                .map(|page| IndexEvent::Searched(Box::new(page))),
            IndexEffect::Exists {
                set_id,
                range_id,
                generation,
            } => (self.exists(set_id, range_id, generation).await).map(IndexEvent::Exists),
            IndexEffect::Outdated {
                set_id,
                range_id,
                generation,
            } => (self.outdated(set_id, range_id, generation).await).map(IndexEvent::Outdated),
            IndexEffect::Count {
                set_id,
                range_id,
                generation,
            } => (self.count(set_id, range_id, generation).await).map(IndexEvent::Counted),
            IndexEffect::Prune {
                set_id,
                range_id,
                keep,
            } => (self.prune(set_id, range_id, keep).await).map(|()| IndexEvent::Pruned),
        };
        answer.unwrap_or_else(|error| {
            IndexEvent::Error(match error {
                KeyIndexError::Missing(_) => IndexError::Missing,
                error => IndexError::Failed(error.to_string()),
            })
        })
    }

    /// Applies `changes` in order to a generation, creating it when missing, and commits.
    pub async fn apply(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        generation: u64,
        changes: Vec<KeyChange>,
    ) -> Result<(), KeyIndexError> {
        let dir = self.directory(set_id, range_id, generation);
        self.blocking(move |indexes| {
            let open = indexes.open_index(&dir, true)?;
            indexes.write_changes(&dir, &open, &changes)
        })
        .await
    }

    /// Searches an existing generation; a missing one is an error, never an empty index.
    pub async fn search(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        generation: u64,
        query: KeyQuery,
    ) -> Result<KeyPage, KeyIndexError> {
        let dir = self.directory(set_id, range_id, generation);
        self.blocking(move |indexes| {
            let open = indexes.open_index(&dir, false)?;
            let mut page = search_keys(&open, &query, indexes.scan_limit, indexes.range_bytes)?;
            page.committed_at = committed_at(&open.index)?;
            Ok(page)
        })
        .await
    }

    /// Whether a generation's directory holds an index of the current schema; an index of an
    /// older schema counts as missing, so the feed builds the next generation beside it.
    pub async fn exists(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        generation: u64,
    ) -> Result<bool, KeyIndexError> {
        let dir = self.directory(set_id, range_id, generation);
        self.blocking(move |indexes| match indexes.open_index(&dir, false) {
            Ok(_) => Ok(true),
            Err(
                KeyIndexError::Missing(_) | KeyIndexError::Tantivy(TantivyError::SchemaError(_)),
            ) => Ok(false),
            Err(error) => Err(error),
        })
        .await
    }

    /// Whether a generation's directory holds an index of an older schema.
    pub async fn outdated(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        generation: u64,
    ) -> Result<bool, KeyIndexError> {
        let dir = self.directory(set_id, range_id, generation);
        self.blocking(move |indexes| match indexes.open_index(&dir, false) {
            Err(KeyIndexError::Tantivy(TantivyError::SchemaError(_))) => Ok(true),
            Ok(_) | Err(KeyIndexError::Missing(_)) => Ok(false),
            Err(error) => Err(error),
        })
        .await
    }

    /// Live keys in a generation as of its last commit; a missing generation holds none.
    pub async fn count(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        generation: u64,
    ) -> Result<u64, KeyIndexError> {
        let dir = self.directory(set_id, range_id, generation);
        self.blocking(move |indexes| match indexes.open_index(&dir, false) {
            Ok(open) => Ok(open.reader.searcher().num_docs()),
            Err(KeyIndexError::Missing(_)) => Ok(0),
            Err(error) => Err(error),
        })
        .await
    }

    /// Removes every generation of a range except `keep`.
    pub async fn prune(
        self: &Arc<Self>,
        set_id: Ulid,
        range_id: Ulid,
        keep: Option<u64>,
    ) -> Result<(), KeyIndexError> {
        let dir = self.range_dir(set_id, range_id);
        let keep = keep.map(|generation| generation.to_string());
        self.blocking(move |indexes| {
            let _creating = (indexes.creating.write()).unwrap_or_else(|poison| poison.into_inner());
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let entry = entry?;
                if keep.as_deref() == entry.file_name().to_str() {
                    continue;
                }
                indexes.forget(&entry.path());
                std::fs::remove_dir_all(entry.path())?;
            }
            if keep.is_none() {
                std::fs::remove_dir_all(&dir).or_else(ignore_missing)?;
                // The set's directory goes with its last range; another range keeps it.
                if let Some(set_dir) = dir.parent() {
                    match std::fs::remove_dir(set_dir) {
                        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
                        other => other.or_else(ignore_missing)?,
                    }
                }
            }
            Ok(())
        })
        .await
    }

    async fn blocking<T, F>(self: &Arc<Self>, work: F) -> Result<T, KeyIndexError>
    where
        T: Send + 'static,
        F: FnOnce(&RangeIndexes) -> Result<T, KeyIndexError> + Send + 'static,
    {
        let permit = (self.permits.clone().acquire_owned().await)
            .map_err(|error| KeyIndexError::Task(error.to_string()))?;
        let indexes = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work(&indexes)
        })
        .await
        .map_err(|error| KeyIndexError::Task(error.to_string()))?
    }

    /// The open index of `dir`. Disk work runs outside the cache lock; a shared directory lock
    /// lets opens run in parallel while keeping `prune` and directory creation exclusive.
    fn open_index(&self, dir: &Path, create: bool) -> Result<OpenIndex, KeyIndexError> {
        if let Some(index) = self.cached_index(dir) {
            return Ok(index);
        }
        {
            let _read = (self.creating.read()).unwrap_or_else(|poison| poison.into_inner());
            if let Some(index) = self.cached_index(dir) {
                return Ok(index);
            }
            if dir.join("meta.json").exists() {
                return Ok(self.cache_index(dir, load_existing(dir)?));
            }
            if !create {
                return Err(KeyIndexError::Missing(dir.to_path_buf()));
            }
        }
        let _write = (self.creating.write()).unwrap_or_else(|poison| poison.into_inner());
        if let Some(index) = self.cached_index(dir) {
            return Ok(index);
        }
        std::fs::create_dir_all(dir)?;
        let index = Index::open_or_create(MmapDirectory::open(dir)?, schema())?;
        Ok(self.cache_index(dir, build_open(index)?))
    }

    fn cached_index(&self, dir: &Path) -> Option<OpenIndex> {
        let open = (self.open.lock()).unwrap_or_else(|poison| poison.into_inner());
        open.get(dir).cloned()
    }

    fn cache_index(&self, dir: &Path, loaded: OpenIndex) -> OpenIndex {
        let mut open = (self.open.lock()).unwrap_or_else(|poison| poison.into_inner());
        if let Some(index) = open.get(dir) {
            return index.clone();
        }
        if open.len() >= OPEN_INDEXES {
            evict_idle(&mut open);
        }
        open.insert(dir.to_path_buf(), loaded.clone());
        loaded
    }

    /// Applies `changes` with the index's kept writer and commits them, so they are durable and
    /// visible to searches when this returns. A failed batch drops the writer.
    fn write_changes(
        &self,
        dir: &Path,
        open: &OpenIndex,
        changes: &[KeyChange],
    ) -> Result<(), KeyIndexError> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut slot = (open.writer.lock()).unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() {
            *slot = Some(open.index.writer_with_num_threads(1, WRITER_BYTES)?);
        }
        self.keep_writer(dir);
        let written = match slot.as_mut() {
            Some(writer) => write_batch(writer, open, changes),
            None => Ok(()),
        };
        if written.is_err() {
            *slot = None;
        }
        written
    }

    /// Marks the writer of `dir` as the most recently used and drops the oldest idle writers
    /// beyond [`OPEN_WRITERS`]; a writer in use stays until a later batch.
    fn keep_writer(&self, dir: &Path) {
        let mut writers = (self.writers.lock()).unwrap_or_else(|poison| poison.into_inner());
        writers.retain(|kept| kept != dir);
        writers.push_back(dir.to_path_buf());
        let open = self
            .open
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut kept = writers.len();
        writers.retain(|candidate| {
            if kept <= OPEN_WRITERS || candidate == dir {
                return true;
            }
            let Some(index) = open.get(candidate) else {
                kept -= 1;
                return false;
            };
            match index.writer.try_lock() {
                Ok(mut writer) => {
                    *writer = None;
                    kept -= 1;
                    false
                }
                Err(_) => true,
            }
        });
    }

    fn forget(&self, dir: &Path) {
        let mut open = self
            .open
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        open.remove(dir);
    }
}

fn load_existing(dir: &Path) -> Result<OpenIndex, KeyIndexError> {
    let index = Index::open(MmapDirectory::open(dir)?)?;
    if index.schema() != schema() {
        return Err(TantivyError::SchemaError("range index schema differs".to_string()).into());
    }
    build_open(index)
}

fn build_open(index: Index) -> Result<OpenIndex, KeyIndexError> {
    let names = TextAnalyzer::builder(SimpleTokenizer::default()).filter(LowerCaser);
    index.tokenizers().register(NAME_ANALYZER, names.build());
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    Ok(OpenIndex {
        index,
        reader,
        writer: Arc::new(Mutex::new(None)),
    })
}

/// Drops the open indexes without a writer that no caller holds. One in use stays, so a later
/// open never starts a second writer or a second reader on its directory.
fn evict_idle(open: &mut HashMap<PathBuf, OpenIndex>) {
    open.retain(|_, index| {
        Arc::strong_count(&index.writer) > 1
            || !matches!(index.writer.try_lock().as_deref(), Ok(None))
    });
}

fn ignore_missing(error: std::io::Error) -> std::io::Result<()> {
    match error.kind() {
        std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(error),
    }
}

fn write_batch(
    writer: &mut IndexWriter,
    open: &OpenIndex,
    changes: &[KeyChange],
) -> Result<(), KeyIndexError> {
    let fields = fields(&open.index.schema())?;
    for change in changes {
        let key = match change {
            KeyChange::Put(entry) => &entry.key,
            KeyChange::Remove(key) => key,
        };
        // A delete only removes documents added before it, so a put replaces the key.
        writer.delete_term(Term::from_field_text(fields.key, key));
        if let KeyChange::Put(entry) = change {
            let mut document = TantivyDocument::default();
            document.add_text(fields.key, &entry.key);
            document.add_text(fields.name, &entry.key);
            document.add_u64(fields.size, entry.size);
            document.add_text(fields.version, entry.version_id.to_string());
            if let Some(terms) = &entry.terms {
                document.add_text(fields.meta_key, &entry.key);
                for token in &terms.text {
                    document.add_text(fields.meta, token);
                }
                for term in &terms.exact {
                    document.add_text(fields.exact, term);
                }
            }
            writer.add_document(document)?;
        }
    }
    // Each commit records its time, so searches learn when the range last changed.
    let since = (SystemTime::now().duration_since(UNIX_EPOCH)).unwrap_or_default();
    let nanos = u64::try_from(since.as_nanos()).unwrap_or(u64::MAX);
    let mut commit = writer.prepare_commit()?;
    commit.set_payload(&nanos.to_string());
    commit.commit()?;
    open.reader.reload()?;
    Ok(())
}

fn committed_at(index: &Index) -> Result<Option<SystemTime>, KeyIndexError> {
    let nanos = (index.load_metas()?.payload).and_then(|payload| payload.parse().ok());
    Ok(nanos.map(|nanos| UNIX_EPOCH + Duration::from_nanos(nanos)))
}

/// The live keys of the window that hold every term of the query, in key order. A query whose
/// rarest term has at most `scan_limit` matches scans them; any other walks the key terms.
fn search_keys(
    open: &OpenIndex,
    query: &KeyQuery,
    scan_limit: u64,
    range_bytes: usize,
) -> Result<KeyPage, KeyIndexError> {
    let fields = fields(&open.index.schema())?;
    let mut analyzer = open.index.tokenizer_for_field(fields.name)?;
    let (mut terms, mut prefixes) = (Vec::new(), Vec::new());
    if let Some(names) = &query.names {
        let mut stream = analyzer.token_stream(names);
        while let Some(token) = stream.next() {
            match token.text.chars().count() >= PREFIX_CHARS {
                true => prefixes.push((fields.name, token.text.clone())),
                false => terms.push(Term::from_field_text(fields.name, &token.text)),
            }
        }
    }
    if let Some(meta) = &query.meta {
        for token in &meta.text {
            match token.chars().count() >= PREFIX_CHARS {
                true => prefixes.push((fields.meta, token.clone())),
                false => terms.push(Term::from_field_text(fields.meta, token)),
            }
        }
        let exact = meta.exact.iter();
        terms.extend(exact.map(|term| Term::from_field_text(fields.exact, term)));
    }
    let searcher = open.reader.searcher();
    if terms.is_empty() && prefixes.is_empty() {
        return walk_keys(&searcher, fields, query, None);
    }
    let mut rarest = u64::MAX;
    for term in &terms {
        rarest = rarest.min(searcher.doc_freq(term)?);
    }
    // A prefix with more matches than the scan limit stays out of the index query: a name prefix
    // is checked on each found key, a metadata prefix by the caller on each loaded version.
    let (mut ranges, mut checked) = (Vec::new(), Vec::new());
    for (field, prefix) in prefixes {
        let found = prefix_freq(&searcher, field, &prefix, scan_limit)?;
        match (found > scan_limit, field == fields.name) {
            (false, _) => ranges.push((found, field, prefix)),
            (true, true) => checked.push(prefix),
            (true, false) => {}
        }
    }
    // A range query holds a bitset of each segment's documents: the rarest ranges that fit the
    // budget are queried, the others fall back like prefixes with too many matches.
    let bitset = (searcher.segment_readers().iter())
        .map(|segment| (segment.max_doc() as usize).div_ceil(8))
        .max()
        .unwrap_or(0);
    ranges.sort_by_key(|(found, ..)| *found);
    let fits = range_bytes.checked_div(bitset).unwrap_or(usize::MAX);
    for (_, field, prefix) in ranges.split_off(fits.min(ranges.len())) {
        if field == fields.name {
            checked.push(prefix);
        }
    }
    for (found, ..) in &ranges {
        rarest = rarest.min(*found);
    }
    let mut page = match rarest > scan_limit {
        true => walk_keys(&searcher, fields, query, Some(&terms))?,
        false => {
            let ranges = ranges.iter().map(|(_, field, prefix)| {
                let end = prefix_upper_bound(prefix.as_bytes());
                let end = end.map_or(Bound::Unbounded, |end| {
                    Bound::Excluded(Term::from_field_bytes(*field, &end))
                });
                let start = Bound::Included(Term::from_field_text(*field, prefix));
                let query: Box<dyn Query> = Box::new(RangeQuery::new(start, end));
                (Occur::Must, query)
            });
            let clauses = (terms.into_iter())
                .map(|term| {
                    let query: Box<dyn Query> =
                        Box::new(TermQuery::new(term, IndexRecordOption::Basic));
                    (Occur::Must, query)
                })
                .chain(ranges)
                .collect();
            let scoring = EnableScoring::disabled_from_searcher(&searcher);
            let weight = BooleanQuery::new(clauses).weight(scoring)?;
            matched_keys(&searcher, weight.as_ref(), query)?
        }
    };
    if !checked.is_empty() {
        page.keys
            .retain(|key| starts_parts(&mut analyzer, key, &checked));
    }
    Ok(page)
}

/// Documents holding a term that starts with `prefix`, counted until the count passes `limit`.
fn prefix_freq(
    searcher: &Searcher,
    field: Field,
    prefix: &str,
    limit: u64,
) -> Result<u64, KeyIndexError> {
    let end = prefix_upper_bound(prefix.as_bytes());
    let mut found = 0u64;
    for segment in searcher.segment_readers() {
        let inverted = segment.inverted_index(field)?;
        let mut range = inverted.terms().range().ge(prefix.as_bytes());
        if let Some(end) = &end {
            range = range.lt(end);
        }
        let mut stream = range.into_stream()?;
        while found <= limit && stream.advance() {
            found += u64::from(stream.value().doc_freq);
        }
    }
    Ok(found)
}

/// Whether every prefix starts one of the name parts of `key`.
fn starts_parts(analyzer: &mut TextAnalyzer, key: &str, prefixes: &[String]) -> bool {
    let mut parts = Vec::new();
    let mut stream = analyzer.token_stream(key);
    while let Some(token) = stream.next() {
        parts.push(token.text.clone());
    }
    (prefixes.iter()).all(|prefix| parts.iter().any(|part| part.starts_with(prefix.as_str())))
}

/// The first `query.limit` live keys of the window that hold every term. Each segment keeps
/// its smallest matching key ordinals, so the work follows the matches, never the range size.
fn matched_keys(
    searcher: &Searcher,
    weight: &dyn Weight,
    query: &KeyQuery,
) -> Result<KeyPage, KeyIndexError> {
    let limit = query.limit.max(1);
    let mut found = BTreeSet::new();
    for segment in searcher.segment_readers() {
        let Some(column) = segment.fast_fields().str(KEY_FIELD)? else {
            continue;
        };
        // Key ordinals follow key order, so the window is one ordinal interval.
        let window =
            (column.dictionary()).term_bounds_to_ord(query.start.as_ref(), query.end.as_ref())?;
        // One more than the limit tells whether the window continues after the page.
        let mut smallest = BinaryHeap::with_capacity(limit + 2);
        let mut scorer = weight.scorer(segment, 1.0)?;
        let mut doc = scorer.doc();
        while doc != TERMINATED {
            let ordinal = (!segment.is_deleted(doc))
                .then(|| column.ords().first(doc))
                .flatten();
            if let Some(ordinal) = ordinal.filter(|ordinal| window.contains(ordinal)) {
                smallest.push(ordinal);
                if smallest.len() > limit + 1 {
                    smallest.pop();
                }
            }
            doc = scorer.advance();
        }
        for ordinal in smallest {
            let mut key = String::new();
            column.ord_to_str(ordinal, &mut key)?;
            found.insert(key);
        }
    }
    let more = found.len() > limit;
    let keys: Vec<String> = found.into_iter().take(limit).collect();
    let last = more.then(|| keys.last().cloned()).flatten();
    Ok(KeyPage {
        examined: keys.len(),
        keys,
        last,
        committed_at: None,
    })
}

/// Walks at most `query.limit` key terms of every segment in key order, never the whole range.
/// Keys up to the smallest segment end are examined everywhere and the page continues after it;
/// with `matching`, a key stays only when its document holds every one of those terms.
fn walk_keys(
    searcher: &Searcher,
    fields: Fields,
    query: &KeyQuery,
    matching: Option<&[Term]>,
) -> Result<KeyPage, KeyIndexError> {
    let limit = query.limit.max(1);
    let mut seen = std::collections::BTreeMap::<String, bool>::new();
    let mut end: Option<String> = None;
    let walked = match query.meta {
        Some(_) => fields.meta_key,
        None => fields.key,
    };
    for segment in searcher.segment_readers() {
        let inverted = segment.inverted_index(walked)?;
        let mut range = inverted.terms().range();
        range = match &query.start {
            Bound::Included(start) => range.ge(start.as_bytes()),
            Bound::Excluded(start) => range.gt(start.as_bytes()),
            Bound::Unbounded => range,
        };
        range = match &query.end {
            Bound::Included(stop) => range.le(stop.as_bytes()),
            Bound::Excluded(stop) => range.lt(stop.as_bytes()),
            Bound::Unbounded => range,
        };
        let mut stream = range.into_stream()?;
        let mut read = 0usize;
        let mut candidates = Vec::new();
        while read < limit && stream.advance() {
            read += 1;
            let key = String::from_utf8_lossy(stream.key()).into_owned();
            let postings = IndexRecordOption::Basic;
            let mut docs = inverted.read_postings_from_terminfo(stream.value(), postings)?;
            let mut alive = None;
            while docs.doc() != TERMINATED && alive.is_none() {
                alive = (!segment.is_deleted(docs.doc())).then_some(docs.doc());
                docs.advance();
            }
            seen.entry(key.clone()).or_default();
            if let Some(doc) = alive {
                candidates.push((doc, key.clone()));
            }
            if read == limit {
                end = Some(end.map_or(key.clone(), |end| end.min(key)));
            }
        }
        // The terms' postings move forward only, so candidates are tested in document order.
        // Each term's postings seek on their own, so the work follows the candidates; an
        // aligned intersection could scan whole postings lists between two of them.
        candidates.sort_unstable();
        let mut postings = Vec::new();
        for term in matching.unwrap_or_default() {
            let inverted = segment.inverted_index(term.field())?;
            postings.push(inverted.read_postings(term, IndexRecordOption::Basic)?);
        }
        for (doc, key) in candidates {
            let holds = postings.iter_mut().all(|postings| match postings {
                Some(postings) if postings.doc() < doc => postings.seek(doc) == doc,
                Some(postings) => postings.doc() == doc,
                None => false,
            });
            *seen.entry(key).or_default() |= holds;
        }
    }
    if let Some(end) = &end {
        seen.retain(|key, _| key <= end);
    }
    let examined = seen.len();
    let keys = (seen.into_iter())
        .filter(|(_, alive)| *alive)
        .map(|(key, _)| key)
        .collect();
    Ok(KeyPage {
        keys,
        examined,
        last: end,
        committed_at: None,
    })
}

#[cfg(test)]
#[path = "key_index_tests.rs"]
mod tests;
