//! Keeps graph deletion states, query results and the counts of the registry in memory.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aruna_core::metadata::MetadataQueryResults;
use aruna_core::metadata::record_counts::RecordCounts;
use lru::LruCache;

use crate::summaries::{
    MetadataSummaryCache, SUMMARY_CACHE_BYTES, SUMMARY_CACHE_ENTRIES, SUMMARY_CACHE_TTL,
};

/// How long a deletion state counts as fresh.
const VISIBILITY_CACHE_TTL: Duration = Duration::from_secs(30);
/// Deletion states kept at once; any other is read from its row again.
const DELETED_KEPT: usize = 1024;
/// Kept counts are renewed at the earliest after this long, or after so many times the time their
/// scan took, so counting a large node takes little of it.
const COUNTS_TTL: Duration = Duration::from_secs(5);
const COUNTS_REST: u32 = 20;
/// Backstop staleness of a cached result; matches the visibility TTL so a query never promises
/// fresher data than the listing path does.
const QUERY_CACHE_TTL: Duration = Duration::from_secs(30);
const CACHE_MAX_ENTRIES: usize = 512;
const CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;
const ENTRY_OVERHEAD: usize = 64;

/// The graph deletion states and the kept counts of the registry, with a generation that every
/// change of a registry record or a deletion state advances. Query results rest on it.
pub(crate) struct VisibilityCache {
    lifecycle_deleted: Mutex<HashMap<String, DeletedEntry>>,
    generation: AtomicU64,
    counts: Mutex<Option<(Arc<RecordCounts>, Instant)>>,
}

struct DeletedEntry {
    deleted: bool,
    expires_at: Instant,
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|lock| lock.into_inner())
}

impl VisibilityCache {
    pub(crate) fn new() -> Self {
        Self {
            lifecycle_deleted: Mutex::new(HashMap::new()),
            generation: AtomicU64::new(0),
            counts: Mutex::new(None),
        }
    }

    pub(crate) fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Takes note that registry records changed, so no query result from before is used again.
    pub(crate) fn records_changed(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// The kept counts, old ones included, and whether they are still fresh.
    pub(crate) fn kept_counts(&self) -> Option<(Arc<RecordCounts>, bool)> {
        let counts = locked(&self.counts);
        (counts.as_ref()).map(|(counts, expires_at)| (counts.clone(), *expires_at > Instant::now()))
    }

    /// Keeps the counts of a scan that took `took`.
    pub(crate) fn keep_counts(&self, counts: Arc<RecordCounts>, took: Duration) {
        let rest = took.saturating_mul(COUNTS_REST).max(COUNTS_TTL);
        *locked(&self.counts) = Some((counts, Instant::now() + rest));
    }

    /// The cached deletion state of one graph, expired ones included, and its freshness.
    pub(crate) fn lifecycle_deleted_any(&self, graph_iri: &str) -> Option<(bool, bool)> {
        let now = Instant::now();
        let lifecycle = locked(&self.lifecycle_deleted);
        (lifecycle.get(graph_iri)).map(|entry| (entry.deleted, entry.expires_at > now))
    }

    pub(crate) fn store_lifecycle_deleted(&self, graph_iri: String, deleted: bool) {
        let mut lifecycle = locked(&self.lifecycle_deleted);
        self.records_changed();
        let now = Instant::now();
        lifecycle.retain(|_, entry| entry.expires_at > now);
        if lifecycle.len() >= DELETED_KEPT
            && let Some(evicted) = lifecycle.keys().next().cloned()
        {
            lifecycle.remove(&evicted);
        }
        let expires_at = now + VISIBILITY_CACHE_TTL;
        lifecycle.insert(
            graph_iri,
            DeletedEntry {
                deleted,
                expires_at,
            },
        );
    }

    /// Forgets the deletion state of a graph.
    pub(crate) fn remove_graph(&self, graph_iri: &str) {
        let mut lifecycle = locked(&self.lifecycle_deleted);
        self.records_changed();
        lifecycle.remove(graph_iri);
    }

    /// Marks every entry expired, so the next read takes the stale path.
    pub(crate) fn expire_now(&self) {
        let expired = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now);
        if let Some((_, expires_at)) = locked(&self.counts).as_mut() {
            *expires_at = expired;
        }
        for entry in locked(&self.lifecycle_deleted).values_mut() {
            entry.expires_at = expired;
        }
    }
}

/// What a write does to the callers who may read its graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Readers {
    Same,
    /// Only the registry tells.
    Unknown,
    Others,
}

/// One write of `graphs`, or of graphs nobody knows yet, from before its commit until it drops.
/// The call that commits holds it, so it also ends when the caller is gone or the call failed.
pub(crate) struct AppliedWrite {
    queries: Arc<QueryCache>,
    graphs: Option<Vec<(String, Readers)>>,
}

impl AppliedWrite {
    pub(crate) fn new(queries: &Arc<QueryCache>, graphs: Option<Vec<String>>) -> Self {
        queries.begin_apply(graphs.as_deref());
        let unknown = |graph_iri| (graph_iri, Readers::Unknown);
        Self {
            queries: queries.clone(),
            graphs: graphs.map(|graphs| graphs.into_iter().map(unknown).collect()),
        }
    }

    /// Notes before the commit what the write does to the readers of each graph.
    pub(crate) fn set_readers(&mut self, readers: impl Fn(&str) -> Readers) {
        for (graph_iri, known) in self.graphs.iter_mut().flatten() {
            *known = readers(graph_iri);
        }
    }
}

impl Drop for AppliedWrite {
    fn drop(&mut self) {
        self.queries.end_apply(self.graphs.take());
    }
}

/// Graphs whose last change [`Recent`] remembers.
const CHANGES_KEPT: usize = 8192;

/// The count of applied writes after the last change of each graph.
#[derive(Default)]
struct Recent {
    counts: HashMap<String, u64>,
    /// Changes up to this count may be forgotten.
    forgotten: u64,
}

impl Recent {
    fn note(&mut self, graph_iri: String, count: u64) {
        self.counts.insert(graph_iri, count);
        if self.counts.len() > CHANGES_KEPT {
            let mut counts: Vec<u64> = self.counts.values().copied().collect();
            let (_, middle, _) = counts.select_nth_unstable(CHANGES_KEPT / 2);
            self.forgotten = self.forgotten.max(*middle);
            let forgotten = self.forgotten;
            self.counts.retain(|_, count| *count > forgotten);
        }
    }

    fn since(&self, graph_iri: &str, since: u64) -> bool {
        let count = self.counts.get(graph_iri);
        since < self.forgotten || count.is_some_and(|count| *count > since)
    }

    /// The graphs of `read` changed after the count `since`, or `None` once some are forgotten.
    fn among(&self, read: impl Fn(&str) -> bool, since: u64) -> Option<Vec<String>> {
        let changed = |(graph_iri, count): &(&String, &u64)| **count > since && read(graph_iri);
        let graphs = self.counts.iter().filter(changed);
        (since >= self.forgotten).then(|| graphs.map(|(graph_iri, _)| graph_iri.clone()).collect())
    }
}

/// Which graphs change now and which did lately, so a read that began before a write can tell.
#[derive(Default)]
struct ChangeLog {
    running: HashMap<String, usize>,
    /// Running writes of graphs nobody knows yet.
    unknown: usize,
    /// Changes that may have come with other readers.
    unsure: Recent,
    /// Changes that did come with other readers.
    moved: Recent,
}

impl ChangeLog {
    fn end(&mut self, graphs: Option<Vec<(String, Readers)>>, count: u64) {
        let Some(graphs) = graphs else {
            self.unknown = self.unknown.saturating_sub(1);
            self.unsure.forgotten = count;
            return;
        };
        for (graph_iri, readers) in graphs {
            if let Some(writes) = self.running.get_mut(&graph_iri) {
                *writes -= 1;
                if *writes == 0 {
                    self.running.remove(&graph_iri);
                }
            }
            match readers {
                Readers::Same => {}
                Readers::Unknown => self.unsure.note(graph_iri, count),
                Readers::Others => self.moved.note(graph_iri, count),
            }
        }
    }

    fn is_unsure(&self, graph_iri: &str, since: u64) -> bool {
        self.unknown > 0
            || self.running.contains_key(graph_iri)
            || self.unsure.since(graph_iri, since)
    }
}

struct QueryEntry {
    results: Arc<MetadataQueryResults>,
    nodes_queried: usize,
    stamp: [u64; 2],
    expires_at: Instant,
    bytes: usize,
}

struct QueryState {
    entries: LruCache<[u8; 32], QueryEntry>,
    bytes: usize,
}

/// Bounded LRU of SPARQL results shared by every caller whose authorization resolves to the
/// same scope. An entry holds only while its stamp, the visibility generation and the count of
/// applied graph writes, is the current one.
pub(crate) struct QueryCache {
    /// RO-Crate summaries by graph and document cursor; a write forgets those of its graphs.
    pub(crate) summaries: MetadataSummaryCache,
    state: Mutex<QueryState>,
    applies: AtomicU64,
    changes: Mutex<ChangeLog>,
    ttl: Duration,
    max_bytes: usize,
}

impl QueryCache {
    pub(crate) fn new() -> Self {
        Self::with_limits(CACHE_MAX_ENTRIES, CACHE_MAX_BYTES, QUERY_CACHE_TTL)
    }

    fn with_limits(max_entries: usize, max_bytes: usize, ttl: Duration) -> Self {
        let capacity = NonZeroUsize::new(max_entries).unwrap_or(NonZeroUsize::MIN);
        Self {
            summaries: MetadataSummaryCache::new(
                SUMMARY_CACHE_ENTRIES,
                SUMMARY_CACHE_BYTES,
                SUMMARY_CACHE_TTL,
            ),
            state: Mutex::new(QueryState {
                entries: LruCache::new(capacity),
                bytes: 0,
            }),
            applies: AtomicU64::new(0),
            changes: Mutex::default(),
            ttl,
            max_bytes,
        }
    }

    fn begin_apply(&self, graphs: Option<&[String]>) {
        let mut changes = locked(&self.changes);
        match graphs {
            None => changes.unknown += 1,
            Some(graphs) => {
                for graph_iri in graphs {
                    *changes.running.entry(graph_iri.clone()).or_default() += 1;
                }
            }
        }
    }

    /// Marks every cached result stale after a write that may have changed `graphs`.
    fn end_apply(&self, graphs: Option<Vec<(String, Readers)>>) {
        for (graph_iri, _) in graphs.iter().flatten() {
            self.summaries.remove(graph_iri);
        }
        let mut changes = locked(&self.changes);
        let count = self.applies.fetch_add(1, Ordering::AcqRel) + 1;
        changes.end(graphs, count);
    }

    /// Whether one of `graph_iris` got other readers after the count `since`, and which of them
    /// may have or may be getting them now.
    pub(crate) fn changed(&self, mut graph_iris: Vec<String>, since: u64) -> (bool, Vec<String>) {
        let changes = locked(&self.changes);
        let moved = |graph_iri: &String| changes.moved.since(graph_iri, since);
        let moved = graph_iris.iter().any(moved);
        graph_iris.retain(|graph_iri| changes.is_unsure(graph_iri, since));
        (moved, graph_iris)
    }

    /// As [`Self::changed`] for a read too large to name its graphs. The second answer is `None`
    /// when every one of them may have changed.
    pub(crate) fn changed_among(
        &self,
        read: impl Fn(&str) -> bool,
        since: u64,
    ) -> (bool, Option<Vec<String>>) {
        let changes = locked(&self.changes);
        let moved = changes.moved.among(&read, since);
        let mut unsure = match changes.unknown {
            0 => changes.unsure.among(&read, since),
            _ => None,
        };
        if let Some(unsure) = &mut unsure {
            let running = changes.running.keys().filter(|graph_iri| read(graph_iri));
            unsure.extend(running.cloned());
        }
        (moved.is_none_or(|moved| !moved.is_empty()), unsure)
    }

    /// The count of applied graph writes.
    pub(crate) fn applied_writes(&self) -> u64 {
        self.applies.load(Ordering::Acquire)
    }

    /// Whether a write runs. Its commit may be there while the results from before it are.
    fn is_changing(&self) -> bool {
        let changes = locked(&self.changes);
        changes.unknown > 0 || !changes.running.is_empty()
    }

    pub(crate) fn stamp(&self, generation: u64) -> [u64; 2] {
        [generation, self.applied_writes()]
    }

    pub(crate) fn get(
        &self,
        key: &[u8; 32],
        stamp: [u64; 2],
        now: Instant,
    ) -> Option<(MetadataQueryResults, usize)> {
        if self.is_changing() {
            return None;
        }
        let (results, nodes_queried) = {
            let mut state = locked(&self.state);
            let entry = state.entries.get(key)?;
            if entry.stamp != stamp || entry.expires_at <= now {
                let bytes = entry.bytes;
                state.entries.pop(key);
                state.bytes = state.bytes.saturating_sub(bytes);
                return None;
            }
            (Arc::clone(&entry.results), entry.nodes_queried)
        };
        // Copied after the lock is released, so other keys wait for no copy.
        Some(((*results).clone(), nodes_queried))
    }

    /// Keeps a result unless a change landed since `stamp`; shared entries make that check
    /// mandatory.
    pub(crate) fn insert(
        &self,
        key: [u8; 32],
        (results, nodes_queried): (MetadataQueryResults, usize),
        (stamp, generation): ([u64; 2], u64),
        now: Instant,
    ) -> bool {
        if stamp != self.stamp(generation) {
            return false;
        }
        let bytes = ENTRY_OVERHEAD.saturating_add(results_bytes(&results));
        if bytes > self.max_bytes {
            return false;
        }
        let entry = QueryEntry {
            results: Arc::new(results),
            nodes_queried,
            stamp,
            expires_at: now + self.ttl,
            bytes,
        };
        let mut state = locked(&self.state);
        if let Some((_, replaced)) = state.entries.push(key, entry) {
            state.bytes = state.bytes.saturating_sub(replaced.bytes);
        }
        state.bytes = state.bytes.saturating_add(bytes);
        while state.bytes > self.max_bytes {
            let Some((_, evicted)) = state.entries.pop_lru() else {
                break;
            };
            state.bytes = state.bytes.saturating_sub(evicted.bytes);
        }
        true
    }
}

fn results_bytes(results: &MetadataQueryResults) -> usize {
    const CELL_OVERHEAD: usize = 48;
    match results {
        MetadataQueryResults::Boolean(_) => 0,
        MetadataQueryResults::Solutions(rows) => (rows.iter())
            .map(|row| {
                (row.iter())
                    .map(|(name, value)| name.len() + value.len() + CELL_OVERHEAD)
                    .sum::<usize>()
                    + CELL_OVERHEAD
            })
            .sum(),
        MetadataQueryResults::Graph(triples) => (triples.iter())
            .map(|(subject, predicate, object)| {
                subject.len() + predicate.len() + object.len() + CELL_OVERHEAD
            })
            .sum(),
    }
}

impl crate::GraphHandle {
    /// Answers a cache effect, or hands any other effect back unchanged, which is no failure.
    #[expect(
        clippy::result_large_err,
        reason = "the error hands an unhandled effect back by value"
    )]
    pub(crate) fn run_cache(
        &self,
        effect: aruna_core::metadata::MetadataEffect,
    ) -> Result<aruna_core::metadata::MetadataEvent, aruna_core::metadata::MetadataEffect> {
        use aruna_core::metadata::{MetadataEffect, MetadataEvent};
        let visibility = &self.inner.visibility;
        let queries = &self.inner.queries;
        let generation = || visibility.current_generation();
        Ok(match effect {
            MetadataEffect::QueryCacheGet { key } => {
                let stamp = queries.stamp(generation());
                let entry = queries.get(&key, stamp, Instant::now()).map(Box::new);
                MetadataEvent::QueryCacheEntry { stamp, entry }
            }
            MetadataEffect::QueryCachePut {
                key,
                stamp,
                results,
                nodes_queried,
            } => {
                let entry = (results, nodes_queried);
                let accepted = queries.insert(key, entry, (stamp, generation()), Instant::now());
                MetadataEvent::QueryCacheStored { accepted }
            }
            MetadataEffect::CreateFailed => {
                self.inner.creates.failed();
                MetadataEvent::CreateNoted
            }
            MetadataEffect::CreatesBuilt { count, lag_ms } => {
                self.inner.creates.built(count, lag_ms);
                MetadataEvent::CreateNoted
            }
            MetadataEffect::QueryCacheStamp => MetadataEvent::QueryCacheEntry {
                stamp: queries.stamp(generation()),
                entry: None,
            },
            MetadataEffect::ChangedGraphs { graph_iris, since } => {
                let (moved, graph_iris) = queries.changed(graph_iris, since);
                MetadataEvent::ChangedGraphs { moved, graph_iris }
            }
            MetadataEffect::CacheGeneration => MetadataEvent::CacheGeneration {
                generation: generation(),
            },
            MetadataEffect::CacheRecords { records, .. } => {
                if !records.is_empty() {
                    visibility.records_changed();
                }
                MetadataEvent::CacheGeneration {
                    generation: generation(),
                }
            }
            MetadataEffect::UncacheRecord { .. } => {
                visibility.records_changed();
                MetadataEvent::CacheGeneration {
                    generation: generation(),
                }
            }
            MetadataEffect::RecordCounts => MetadataEvent::RecordCounts {
                counts: visibility.kept_counts(),
            },
            MetadataEffect::KeepCounts { counts, took_ms } => {
                visibility.keep_counts(counts, Duration::from_millis(took_ms));
                MetadataEvent::CountsKept
            }
            MetadataEffect::DeletionMark { graph_iri } => MetadataEvent::DeletionMark {
                deleted: matches!(
                    visibility.lifecycle_deleted_any(&graph_iri),
                    Some((true, _))
                ),
            },
            MetadataEffect::MarkDeletion { graph_iri, deleted } => {
                visibility.store_lifecycle_deleted(graph_iri, deleted);
                MetadataEvent::DeletionMarked
            }
            MetadataEffect::ForgetGraph { graph_iri } => {
                visibility.remove_graph(&graph_iri);
                visibility.store_lifecycle_deleted(graph_iri, true);
                MetadataEvent::DeletionMarked
            }
            other => return Err(other),
        })
    }

    /// Marks the kept counts and deletion states expired, so the next read takes the stale path.
    pub fn expire_caches(&self) {
        self.inner.visibility.expire_now();
    }
}

#[cfg(test)]
#[path = "caches_tests.rs"]
mod tests;
