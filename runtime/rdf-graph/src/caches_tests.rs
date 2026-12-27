//! Tests the query cache bounds and stamps, and the registry and deletion-state cache.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use super::*;

const TTL: Duration = Duration::from_secs(30);

fn cache() -> QueryCache {
    QueryCache::with_limits(8, 1 << 20, TTL)
}

fn key(seed: u8) -> [u8; 32] {
    [seed; 32]
}

fn rows(count: usize) -> (MetadataQueryResults, usize) {
    let rows = (0..count)
        .map(|index| BTreeMap::from([("name".to_string(), format!("value-{index:06}"))]))
        .collect();
    (MetadataQueryResults::Solutions(rows), 1)
}

#[test]
fn returns_stored_entry() {
    let cache = cache();
    let stamp = cache.stamp(7);
    let now = Instant::now();
    assert!(cache.insert(key(1), rows(3), (stamp, 7), now));
    assert_eq!(cache.get(&key(1), stamp, now), Some(rows(3)));
    assert_eq!(cache.get(&key(2), stamp, now), None);
}

#[test]
fn stale_generation_misses() {
    let cache = cache();
    let now = Instant::now();
    cache.insert(key(1), rows(1), (cache.stamp(1), 1), now);
    assert_eq!(cache.get(&key(1), cache.stamp(2), now), None);
    // The miss also drops the entry instead of resurrecting it later.
    assert_eq!(cache.get(&key(1), cache.stamp(1), now), None);
}

#[test]
fn apply_bump_invalidates() {
    let cache = cache();
    let now = Instant::now();
    cache.insert(key(1), rows(1), (cache.stamp(1), 1), now);
    cache.begin_apply(None);
    cache.end_apply(None);
    assert_eq!(cache.get(&key(1), cache.stamp(1), now), None);
}

// Results from before a write are not served while its commit may already be there.
#[test]
fn running_write_misses() {
    let cache = Arc::new(cache());
    let now = Instant::now();
    cache.insert(key(1), rows(1), (cache.stamp(1), 1), now);
    let write = AppliedWrite::new(&cache, Some(vec!["one".to_string()]));
    assert_eq!(cache.get(&key(1), cache.stamp(1), now), None);
    drop(write);
    cache.insert(key(1), rows(1), (cache.stamp(1), 1), now);
    assert!(cache.get(&key(1), cache.stamp(1), now).is_some());
}

fn changed(cache: &QueryCache, since: u64) -> (bool, Vec<String>) {
    let asked = ["one", "two", "three"].map(str::to_string).to_vec();
    cache.changed(asked, since)
}

// A read finds each graph that changed since it began or changes still, and no other one. What
// the log forgot counts as changed.
#[test]
fn log_names_changes() {
    let cache = Arc::new(cache());
    let now = || cache.stamp(0)[1];
    let unsure = |since| changed(&cache, since).1;
    let write = |graph: &str| AppliedWrite::new(&cache, Some(vec![graph.to_string()]));
    let (start, one) = (now(), write("one"));
    assert_eq!(unsure(start), ["one"]);
    drop(one);
    let after = now();
    assert_eq!(unsure(start), ["one"]);
    assert!(unsure(after).is_empty());
    let (first, second) = (write("two"), write("two"));
    drop(first);
    assert_eq!(unsure(now()), ["two"]);
    drop(second);
    assert!(unsure(now()).is_empty());

    let unknown = AppliedWrite::new(&cache, None);
    assert_eq!(unsure(now()).len(), 3);
    let during = now();
    drop(unknown);
    assert_eq!(unsure(during).len(), 3);
    assert!(unsure(now()).is_empty());

    let start = now();
    for index in 0..=CHANGES_KEPT {
        drop(write(&format!("other {index}")));
    }
    assert_eq!(unsure(start).len(), 3, "the log may have forgotten them");
    assert!(unsure(now()).is_empty());
    assert!(!changed(&cache, 0).0, "nobody else may read any of them");
}

// A write that is known to keep its readers concerns no read once it ended. One that brought
// others is told apart, however many graphs were created since.
#[test]
fn log_names_readers() {
    let cache = Arc::new(cache());
    let write = |graph: &str, readers| {
        let mut write = AppliedWrite::new(&cache, Some(vec![graph.to_string()]));
        write.set_readers(|_| readers);
        drop(write);
    };
    let start = cache.stamp(0)[1];
    write("one", Readers::Same);
    assert_eq!(changed(&cache, start), (false, Vec::new()));
    write("two", Readers::Others);
    let after = cache.stamp(0)[1];
    for index in 0..=CHANGES_KEPT {
        write(&format!("other {index}"), Readers::Unknown);
    }
    assert!(changed(&cache, start).0);
    assert!(!changed(&cache, after).0);
}

#[test]
fn insert_checks_generation() {
    // Keys are shared by digest, so a result evaluated across a visibility change would leak.
    let cache = cache();
    let now = Instant::now();
    let stamp = cache.stamp(1);
    assert!(!cache.insert(key(1), rows(1), (stamp, 2), now));
    assert_eq!(cache.get(&key(1), stamp, now), None);
    assert!(cache.insert(key(1), rows(1), (stamp, 1), now));
}

#[test]
fn byte_budget_evicts() {
    let cache = QueryCache::with_limits(64, 4096, TTL);
    let stamp = cache.stamp(1);
    let now = Instant::now();
    for seed in 0..16 {
        assert!(cache.insert(key(seed), rows(4), (stamp, 1), now));
    }
    assert!(cache.get(&key(15), stamp, now).is_some());
    assert_eq!(cache.get(&key(0), stamp, now), None);
    // A result larger than the whole budget is never admitted.
    assert!(!cache.insert(key(99), rows(4096), (stamp, 1), now));
}

#[test]
fn capacity_evicts_bytes() {
    let entry_bytes = ENTRY_OVERHEAD + results_bytes(&rows(4).0);
    let cache = QueryCache::with_limits(2, 2 * entry_bytes, TTL);
    let stamp = cache.stamp(1);
    let now = Instant::now();
    for seed in 0..3 {
        assert!(cache.insert(key(seed), rows(4), (stamp, 1), now));
    }
    // The capacity eviction releases the evicted bytes; leaked bytes would evict a live entry.
    assert_eq!(cache.get(&key(0), stamp, now), None);
    assert!(cache.get(&key(1), stamp, now).is_some());
    assert!(cache.get(&key(2), stamp, now).is_some());
    // Replacing a key subtracts the old entry's bytes exactly once.
    assert!(cache.insert(key(1), rows(4), (stamp, 1), now));
    assert!(cache.get(&key(1), stamp, now).is_some());
    assert!(cache.get(&key(2), stamp, now).is_some());
}

#[test]
fn ttl_expires_entry() {
    let cache = cache();
    let stamp = cache.stamp(1);
    let now = Instant::now();
    cache.insert(key(1), rows(1), (stamp, 1), now);
    let before = now + TTL - Duration::from_secs(1);
    assert!(cache.get(&key(1), stamp, before).is_some());
    assert_eq!(cache.get(&key(1), stamp, now + TTL), None);
}

// The deletion state of a graph while it is fresh.
fn deleted(cache: &VisibilityCache, graph_iri: &str) -> Option<bool> {
    let (deleted, fresh) = cache.lifecycle_deleted_any(graph_iri)?;
    fresh.then_some(deleted)
}

// Every change of a record or a deletion state ends the query results from before it.
#[test]
fn changes_advance_generation() {
    let cache = VisibilityCache::new();
    let mut last = cache.current_generation();
    let mut advanced = |cache: &VisibilityCache| {
        let now = cache.current_generation();
        std::mem::replace(&mut last, now) < now
    };
    cache.records_changed();
    assert!(advanced(&cache));
    cache.store_lifecycle_deleted("graph".to_string(), true);
    assert!(advanced(&cache));
    cache.remove_graph("graph");
    assert!(advanced(&cache));
    assert_eq!(deleted(&cache, "graph"), None);
}

#[test]
fn deletion_states_expire() {
    let cache = VisibilityCache::new();
    cache.store_lifecycle_deleted("graph".to_string(), true);
    assert_eq!(deleted(&cache, "graph"), Some(true));
    cache.expire_now();
    assert_eq!(deleted(&cache, "graph"), None);
    let stale = cache.lifecycle_deleted_any("graph");
    assert_eq!(stale, Some((true, false)), "an old mark still tells");
    for index in 0..=DELETED_KEPT {
        cache.store_lifecycle_deleted(format!("graph {index}"), false);
    }
    assert_eq!(locked(&cache.lifecycle_deleted).len(), DELETED_KEPT);
}

// The counts of a long scan are kept longer than those of a short one.
#[test]
fn counts_rest_longer() {
    let cache = VisibilityCache::new();
    assert_eq!(cache.kept_counts(), None);
    let counts = Arc::new(RecordCounts::default());
    let rests = [Duration::ZERO, Duration::from_secs(60)].map(|took| {
        cache.keep_counts(counts.clone(), took);
        assert_eq!(cache.kept_counts(), Some((counts.clone(), true)));
        let kept = locked(&cache.counts);
        kept.as_ref()
            .map(|(_, expires_at)| expires_at.duration_since(Instant::now()))
    });
    assert!(rests[0] < rests[1]);
    cache.expire_now();
    assert_eq!(cache.kept_counts(), Some((counts, false)));
}
