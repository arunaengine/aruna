//! Caches RO-Crate summaries keyed by graph IRI and document cursor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lru::LruCache;
use ulid::Ulid;

// Two maximum-size list pages worth of documents, capped by bytes so a few unusually large
// summaries cannot grow the cache without bound.
pub(crate) const SUMMARY_CACHE_ENTRIES: usize = 2_048;
pub(crate) const SUMMARY_CACHE_BYTES: usize = 32 * 1024 * 1024;
/// Backstop staleness bound, matching the visibility and query cache TTLs, so
/// any coherence hole between the registry cursor and the local graph content
/// expires instead of surviving until the next event or eviction.
pub(crate) const SUMMARY_CACHE_TTL: Duration = Duration::from_secs(30);

/// RO-Crate summary cache keyed by `(graph_iri, cursor)`, where the cursor is
/// the document's `last_event_id`. A write may change the content under one
/// cursor, so it removes the summary and what readers of the old content render.
pub(crate) struct MetadataSummaryCache {
    state: Mutex<SummaryCacheState>,
    ttl: Duration,
    max_bytes: usize,
}

struct SummaryCacheState {
    entries: LruCache<String, SummaryEntry>,
    bytes: usize,
    /// What the reads of each graph answered since the last write that changed it.
    renders: LruCache<String, Render>,
    /// The last number given to such reads.
    rendered: u64,
}

/// The summary of a graph as no write has changed it since.
struct Render {
    /// All reads share it until a write changes the graph.
    number: u64,
    /// The digest of the text once it is there.
    digest: Option<u64>,
}

struct SummaryEntry {
    cursor: Ulid,
    summary: Arc<str>,
    expires_at: Instant,
}

impl MetadataSummaryCache {
    pub(crate) fn new(max_entries: usize, max_bytes: usize, ttl: Duration) -> Self {
        let capacity = NonZeroUsize::new(max_entries).unwrap_or(NonZeroUsize::MIN);
        Self {
            state: Mutex::new(SummaryCacheState {
                entries: LruCache::new(capacity),
                bytes: 0,
                renders: LruCache::new(capacity),
                rendered: 0,
            }),
            ttl,
            max_bytes,
        }
    }

    /// Only one summary per graph is retained, so a cursor advance both misses
    /// and frees the superseded entry.
    pub(crate) fn get(&self, graph_iri: &str, cursor: Ulid, now: Instant) -> Option<Arc<str>> {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        let entry = state.entries.get(graph_iri)?;
        if entry.expires_at <= now {
            let size = entry_size(graph_iri, &entry.summary);
            state.entries.pop(graph_iri);
            state.bytes = state.bytes.saturating_sub(size);
            return None;
        }
        (entry.cursor == cursor).then(|| entry.summary.clone())
    }

    /// Notes that a summary is about to be read, and answers the number to finish it with.
    pub(crate) fn begin(&self, graph_iri: &str) -> u64 {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        if let Some(render) = state.renders.get(graph_iri) {
            return render.number;
        }
        state.rendered += 1;
        let render = Render {
            number: state.rendered,
            digest: None,
        };
        let number = render.number;
        state.renders.put(graph_iri.to_string(), render);
        number
    }

    /// The text that a read with this number answered.
    pub(crate) fn finish(&self, graph_iri: &str, number: u64, summary: &str) {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        let render = state.renders.get_mut(graph_iri);
        if let Some(render) = render.filter(|render| render.number == number) {
            render.digest = Some(digest_of(summary));
        }
    }

    /// Caches a summary its reader checked, unless a write changed the graph since it was read.
    pub(crate) fn keep(&self, graph_iri: &str, cursor: Ulid, summary: &str, now: Instant) {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        let digest = Some(digest_of(summary));
        let render = state.renders.peek(graph_iri);
        if render.is_some_and(|render| render.digest == digest) {
            self.store(&mut state, graph_iri, (cursor, summary), now);
        }
    }

    fn store(
        &self,
        state: &mut SummaryCacheState,
        graph_iri: &str,
        (cursor, summary): (Ulid, &str),
        now: Instant,
    ) {
        let size = entry_size(graph_iri, summary);
        if size > self.max_bytes {
            return;
        }
        let entry = SummaryEntry {
            cursor,
            summary: Arc::from(summary),
            expires_at: now + self.ttl,
        };
        if let Some((key, replaced)) = state.entries.push(graph_iri.to_string(), entry) {
            state.bytes = state
                .bytes
                .saturating_sub(entry_size(&key, &replaced.summary));
        }
        state.bytes = state.bytes.saturating_add(size);
        while state.bytes > self.max_bytes {
            let Some((key, evicted)) = state.entries.pop_lru() else {
                break;
            };
            state.bytes = state
                .bytes
                .saturating_sub(entry_size(&key, &evicted.summary));
        }
    }

    /// Forgets the summary of a graph a write changed, and any read of it that still runs.
    pub(crate) fn remove(&self, graph_iri: &str) {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        state.renders.pop(graph_iri);
        if let Some(removed) = state.entries.pop(graph_iri) {
            state.bytes = state
                .bytes
                .saturating_sub(entry_size(graph_iri, &removed.summary));
        }
    }

    /// Forgets everything after a write that does not tell which graphs it changed.
    pub(crate) fn clear(&self) {
        let mut state = self.state.lock().unwrap_or_else(|lock| lock.into_inner());
        state.renders.clear();
        state.entries.clear();
        state.bytes = 0;
    }

    /// Caches a summary as a read of the graph does.
    #[cfg(test)]
    fn insert(&self, graph_iri: &str, cursor: Ulid, summary: &str, now: Instant) {
        let number = self.begin(graph_iri);
        self.finish(graph_iri, number, summary);
        self.keep(graph_iri, cursor, summary, now);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .entries
            .len()
    }
}

fn digest_of(summary: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    summary.hash(&mut hasher);
    hasher.finish()
}

fn entry_size(graph_iri: &str, summary: &str) -> usize {
    graph_iri.len() + summary.len()
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    const TTL: Duration = Duration::from_secs(30);

    fn cache(max_entries: usize, max_bytes: usize) -> MetadataSummaryCache {
        MetadataSummaryCache::new(max_entries, max_bytes, TTL)
    }

    #[test]
    fn hit_returns_entry() {
        let cache = cache(4, 1024);
        let cursor = Ulid::from_parts(1, 1);
        let now = Instant::now();
        cache.insert("urn:graph:a", cursor, "{\"@graph\":[]}", now);

        assert_eq!(
            cache.get("urn:graph:a", cursor, now).as_deref(),
            Some("{\"@graph\":[]}")
        );
        assert!(cache.get("urn:graph:b", cursor, now).is_none());
    }

    #[test]
    fn cursor_advance_misses() {
        // A stale summary must never survive an update of the same document.
        let cache = cache(4, 1024);
        let first = Ulid::from_parts(2, 2);
        let second = Ulid::from_parts(3, 3);
        let now = Instant::now();
        cache.insert("urn:graph:a", first, "stale", now);

        assert!(cache.get("urn:graph:a", second, now).is_none());
        cache.insert("urn:graph:a", second, "fresh", now);
        assert_eq!(
            cache.get("urn:graph:a", second, now).as_deref(),
            Some("fresh")
        );
        assert!(cache.get("urn:graph:a", first, now).is_none());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn budget_evicts_lru() {
        let cache = cache(8, 32);
        let cursor = Ulid::from_parts(4, 4);
        let now = Instant::now();
        cache.insert("a", cursor, &"x".repeat(15), now);
        cache.insert("b", cursor, &"y".repeat(15), now);
        assert_eq!(cache.len(), 2);

        cache.insert("c", cursor, &"z".repeat(15), now);
        assert_eq!(cache.len(), 2);
        assert!(cache.get("a", cursor, now).is_none());
        assert!(cache.get("b", cursor, now).is_some());
        assert!(cache.get("c", cursor, now).is_some());
    }

    #[test]
    fn oversized_entry_skipped() {
        let cache = cache(4, 16);
        let cursor = Ulid::from_parts(5, 5);
        let now = Instant::now();
        cache.insert("a", cursor, &"x".repeat(64), now);

        assert!(cache.get("a", cursor, now).is_none());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn remove_frees_budget() {
        let cache = cache(4, 32);
        let cursor = Ulid::from_parts(6, 6);
        let now = Instant::now();
        cache.insert("a", cursor, &"x".repeat(20), now);
        cache.remove("a");
        cache.insert("b", cursor, &"y".repeat(20), now);

        assert!(cache.get("b", cursor, now).is_some());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn sync_drops_summaries() {
        // Document sync can land content under a cursor a listing already
        // cached, so only the synced graph loses its entry and its bytes.
        let cache = cache(4, 32);
        let cursor = Ulid::from_parts(7, 7);
        let now = Instant::now();
        let kept = "y".repeat(10);
        cache.insert("a", cursor, &"x".repeat(10), now);
        cache.insert("b", cursor, &kept, now);
        cache.remove("a");

        assert!(cache.get("a", cursor, now).is_none());
        assert_eq!(
            cache.get("b", cursor, now).as_deref(),
            Some(kept.as_str()),
            "a graph the sync never touched must keep its summary"
        );
        assert_eq!(cache.len(), 1);
        // Only fits if removing "a" released its bytes as well as its slot.
        cache.insert("c", cursor, &"z".repeat(20), now);
        assert!(cache.get("c", cursor, now).is_some());
        assert!(cache.get("b", cursor, now).is_some());
    }

    #[test]
    fn late_reads_dropped() {
        // A reader that began before a write keeps nothing. Without a write the first one that
        // finishes fills the cache, also while others still read.
        let cache = cache(4, 1024);
        let cursor = Ulid::from_parts(9, 9);
        let now = Instant::now();
        let old = cache.begin("a");
        cache.remove("a");
        cache.finish("a", old, "old");
        cache.keep("a", cursor, "old", now);
        assert!(cache.get("a", cursor, now).is_none());

        let first = cache.begin("a");
        cache.finish("a", old, "old");
        cache.keep("a", cursor, "old", now);
        assert!(cache.get("a", cursor, now).is_none());
        cache.finish("a", first, "new");
        cache.begin("a");
        cache.keep("a", cursor, "new", now);
        assert_eq!(cache.get("a", cursor, now).as_deref(), Some("new"));
        cache.clear();
        cache.keep("a", cursor, "new", now);
        assert!(cache.get("a", cursor, now).is_none());
    }

    #[test]
    fn expired_entry_misses() {
        // The TTL bounds any coherence hole the cursor key cannot see.
        let cache = cache(4, 1024);
        let cursor = Ulid::from_parts(8, 8);
        let now = Instant::now();
        cache.insert("a", cursor, "summary", now);
        let fresh = now + TTL - Duration::from_secs(1);

        assert!(cache.get("a", cursor, fresh).is_some());
        assert!(cache.get("a", cursor, now + TTL).is_none());
        assert_eq!(cache.len(), 0);
    }
}
