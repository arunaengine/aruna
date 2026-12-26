//! Tests the key index: ordered search, paging, term walks, schema versions and eviction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::key_index::{IndexedKey, MetaTerms};

fn set() -> Ulid {
    Ulid::from_bytes([1; 16])
}

fn range() -> Ulid {
    Ulid::from_bytes([2; 16])
}

fn put(key: &str) -> KeyChange {
    KeyChange::Put(IndexedKey {
        key: key.to_string(),
        size: 1,
        version_id: Ulid::from_bytes([3; 16]),
        terms: None,
    })
}

fn query(start: Bound<&str>, end: Bound<&str>, names: Option<&str>, limit: usize) -> KeyQuery {
    KeyQuery {
        start: start.map(str::to_string),
        end: end.map(str::to_string),
        names: names.map(str::to_string),
        meta: None,
        limit,
    }
}

// Each effect answers with its own event; a missing generation is a typed refusal.
#[tokio::test]
async fn executes_effects() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let (set_id, range_id) = (set(), range());
    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    let search = IndexEffect::Search {
        set_id,
        range_id,
        generation: 1,
        query: all,
    };
    assert_eq!(
        indexes.execute(search.clone()).await,
        IndexEvent::Error(IndexError::Missing)
    );
    let changes = vec![put("a"), put("b")];
    let apply = IndexEffect::Apply {
        set_id,
        range_id,
        generation: 1,
        changes,
    };
    assert_eq!(indexes.execute(apply).await, IndexEvent::Applied);
    let IndexEvent::Searched(page) = indexes.execute(search).await else {
        panic!("a search answers with a page");
    };
    assert_eq!(page.keys, ["a", "b"]);
    let generation = 1;
    let exists = IndexEffect::Exists {
        set_id,
        range_id,
        generation,
    };
    assert_eq!(indexes.execute(exists).await, IndexEvent::Exists(true));
    let outdated = IndexEffect::Outdated {
        set_id,
        range_id,
        generation,
    };
    assert_eq!(indexes.execute(outdated).await, IndexEvent::Outdated(false));
    let count = IndexEffect::Count {
        set_id,
        range_id,
        generation,
    };
    assert_eq!(indexes.execute(count.clone()).await, IndexEvent::Counted(2));
    let prune = IndexEffect::Prune {
        set_id,
        range_id,
        keep: None,
    };
    assert_eq!(indexes.execute(prune).await, IndexEvent::Pruned);
    assert_eq!(indexes.execute(count).await, IndexEvent::Counted(0));
}

#[tokio::test]
async fn searches_keys_ordered() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let keys = [
        "run-2/reads.fastq",
        "run-1/sample_a.fastq",
        "run-1/sample_b.bam",
    ];
    let changes = keys.iter().map(|key| put(key)).collect();
    indexes.apply(set(), range(), 1, changes).await.unwrap();

    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    let found = indexes.search(set(), range(), 1, all).await.unwrap().keys;
    assert_eq!(
        found,
        [
            "run-1/sample_a.fastq",
            "run-1/sample_b.bam",
            "run-2/reads.fastq"
        ]
    );

    let prefix = query(
        Bound::Included("run-1/"),
        Bound::Excluded("run-10"),
        None,
        10,
    );
    let found = indexes
        .search(set(), range(), 1, prefix)
        .await
        .unwrap()
        .keys;
    assert_eq!(found.len(), 2, "the prefix window holds both run-1 keys");

    let names = query(Bound::Unbounded, Bound::Unbounded, Some("FASTQ"), 10);
    let found = indexes.search(set(), range(), 1, names).await.unwrap().keys;
    assert_eq!(found, ["run-1/sample_a.fastq", "run-2/reads.fastq"]);

    let after = query(
        Bound::Excluded("run-1/sample_a.fastq"),
        Bound::Unbounded,
        None,
        1,
    );
    let found = indexes.search(set(), range(), 1, after).await.unwrap();
    assert_eq!(
        found.keys,
        ["run-1/sample_b.bam"],
        "continues after the key, bounded"
    );
    assert_eq!(found.last.as_deref(), Some("run-1/sample_b.bam"));
}

#[tokio::test]
async fn replaces_and_removes() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let changes = vec![put("a/x"), put("a/x"), put("b/y")];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    let found = indexes
        .search(set(), range(), 1, all.clone())
        .await
        .unwrap();
    assert_eq!(
        found.keys,
        ["a/x", "b/y"],
        "a replayed put keeps one document"
    );

    let changes = vec![KeyChange::Remove("a/x".to_string())];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let found = indexes.search(set(), range(), 1, all).await.unwrap();
    assert_eq!(found.keys, ["b/y"]);
}

// A rare name far into the range is the first page's hit, with no empty pages before it.
#[tokio::test]
async fn rare_name_found() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let mut changes: Vec<_> = (0..3_000).map(|n| put(&format!("k/{n:05}.bam"))).collect();
    changes.push(put("k/02990.fastq"));
    indexes.apply(set(), range(), 1, changes).await.unwrap();

    let names = query(Bound::Unbounded, Bound::Unbounded, Some("fastq"), 2);
    let first = indexes.search(set(), range(), 1, names).await.unwrap();
    assert_eq!(first.keys, ["k/02990.fastq"]);
    assert_eq!(first.last, None, "an empty rest means no more hits");
}

// Every name token must match, and a page continues right after its last hit.
#[tokio::test]
async fn names_paged_hits() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let keys = [
        "a/s1.fastq",
        "b/s1.bam",
        "c/s1.fastq",
        "d/s2.fastq",
        "e/s1.fastq",
    ];
    let changes = keys.map(put).to_vec();
    indexes.apply(set(), range(), 1, changes).await.unwrap();

    let both = query(Bound::Unbounded, Bound::Unbounded, Some("s1 FASTQ"), 2);
    let first = indexes.search(set(), range(), 1, both).await.unwrap();
    assert_eq!(first.keys, ["a/s1.fastq", "c/s1.fastq"]);
    assert_eq!(first.last.as_deref(), Some("c/s1.fastq"));
    let rest = query(
        Bound::Excluded("c/s1.fastq"),
        Bound::Unbounded,
        Some("s1 fastq"),
        2,
    );
    let second = indexes.search(set(), range(), 1, rest).await.unwrap();
    assert_eq!(second.keys, ["e/s1.fastq"]);
    assert_eq!(second.last, None);

    // Removed and replaced keys stay out of term matches like they do of the key walk.
    let changes = vec![
        KeyChange::Remove("a/s1.fastq".to_string()),
        put("c/s1.fastq"),
    ];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let again = query(Bound::Unbounded, Bound::Unbounded, Some("s1 fastq"), 10);
    let found = indexes.search(set(), range(), 1, again).await.unwrap();
    assert_eq!(found.keys, ["c/s1.fastq", "e/s1.fastq"]);
}

// A long name part is found by its start, like a short one.
#[tokio::test]
async fn long_names_match() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let key = format!("runs/sample{}.csv", "x".repeat(60));
    let changes = vec![put(&key)];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let part = format!("SAMPLE{}", "x".repeat(60));
    for names in ["sample", part.as_str()] {
        let names = query(Bound::Unbounded, Bound::Unbounded, Some(names), 10);
        let found = indexes.search(set(), range(), 1, names).await.unwrap();
        assert_eq!(found.keys, [key.as_str()]);
    }
}

// A term too common to scan walks a bounded number of keys per page and still continues
// to every hit, while a rare term of the same index is scanned.
#[tokio::test]
async fn name_prefixes_match() {
    let dir = tempfile::tempdir().unwrap();
    let keys = ["SAMD00012345/a.fna", "SAMN00000001/b.fna", "sa/sample.txt"];
    for scan in [MATCH_SCAN_LIMIT, 0] {
        let indexes = Arc::new(RangeIndexes::with_scan(
            dir.path().join(scan.to_string()),
            scan,
        ));
        let changes = keys.iter().map(|key| put(key)).collect();
        indexes.apply(set(), range(), 1, changes).await.unwrap();
        let names = |text: &str| query(Bound::Unbounded, Bound::Unbounded, Some(text), 10);
        let found = indexes
            .search(set(), range(), 1, names("SAMD"))
            .await
            .unwrap();
        assert_eq!(found.keys, ["SAMD00012345/a.fna"], "scan limit {scan}");
        let found = indexes
            .search(set(), range(), 1, names("sa"))
            .await
            .unwrap();
        assert_eq!(found.keys, ["sa/sample.txt"], "short words stay exact");
        let found = indexes
            .search(set(), range(), 1, names("AMD0"))
            .await
            .unwrap();
        assert!(
            found.keys.is_empty(),
            "only the start of a name part matches"
        );
    }
}

#[tokio::test]
async fn range_budget_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = RangeIndexes::new(dir.path()).with_range_bytes(0);
    let indexes = Arc::new(indexes);
    let changes = vec![
        described("a/", &["samd00012345"], &[]),
        described("b/", &["samn00000001"], &[]),
        put("SAMD00012345/a.fna"),
    ];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let names = query(Bound::Unbounded, Bound::Unbounded, Some("SAMD"), 10);
    let page = indexes.search(set(), range(), 1, names).await.unwrap();
    assert_eq!(
        page.keys,
        ["SAMD00012345/a.fna"],
        "name prefixes are checked on keys"
    );
    let page = indexes
        .search(set(), range(), 1, meta(&["samd"], &[], 10, None))
        .await;
    let found = page.unwrap().keys;
    assert_eq!(
        found,
        ["a/", "b/"],
        "metadata prefixes are left to the version check"
    );
}

#[tokio::test]
async fn common_term_walks() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::with_scan(dir.path(), 2));
    let key = |n: usize| match (n % 3, n) {
        (_, 29) => format!("k/{n:03}-unique.bam"),
        (0, _) => format!("k/{n:03}-common.bam"),
        _ => format!("k/{n:03}-other.bam"),
    };
    let mut changes: Vec<_> = (0..30).map(|n| put(&key(n))).collect();
    changes.push(KeyChange::Remove(key(3)));
    indexes.apply(set(), range(), 1, changes).await.unwrap();

    let mut found = Vec::new();
    let mut after = Bound::Unbounded;
    loop {
        let page = query(
            after.as_ref().map(String::as_str),
            Bound::Unbounded,
            Some("common"),
            5,
        );
        let page = indexes.search(set(), range(), 1, page).await.unwrap();
        assert!(page.examined <= 5, "a page examines at most its limit");
        found.extend(page.keys);
        match page.last {
            Some(last) => after = Bound::Excluded(last),
            None => break,
        }
    }
    let common: Vec<_> = (0..30).step_by(3).filter(|n| *n != 3).map(key).collect();
    assert_eq!(found, common);

    let rare = query(Bound::Unbounded, Bound::Unbounded, Some("unique"), 5);
    let rare = indexes.search(set(), range(), 1, rare).await.unwrap();
    assert_eq!((rare.keys, rare.last), (vec![key(29)], None));
}

// Two common terms in alternating documents are tested per walked candidate, each page
// bounded by its limit, and only documents holding both are hits.
#[tokio::test]
async fn common_pair_walks() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::with_scan(dir.path(), 2));
    let key = |n: usize| match (n % 8, n % 2) {
        (0, _) => format!("k/{n:03}-alpha-beta.bam"),
        (_, 0) => format!("k/{n:03}-alpha.bam"),
        _ => format!("k/{n:03}-beta.bam"),
    };
    let changes = (0..40).map(|n| put(&key(n))).collect();
    indexes.apply(set(), range(), 1, changes).await.unwrap();

    let (mut found, mut pages) = (Vec::new(), 0);
    let mut after = Bound::Unbounded;
    loop {
        let start = after.as_ref().map(String::as_str);
        let page = query(start, Bound::Unbounded, Some("alpha beta"), 3);
        let page = indexes.search(set(), range(), 1, page).await.unwrap();
        assert!(page.examined <= 3, "a page examines at most its limit");
        pages += 1;
        found.extend(page.keys);
        match page.last {
            Some(last) => after = Bound::Excluded(last),
            None => break,
        }
    }
    let both: Vec<_> = (0..40).step_by(8).map(key).collect();
    assert_eq!(found, both);
    assert_eq!(pages, 14, "the walk moves three keys a page");
}

// An index written with an older schema reads as missing, so the feed builds it again.
#[tokio::test]
async fn older_schema_outdated() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let older = indexes.directory(set(), range(), 1);
    std::fs::create_dir_all(&older).unwrap();
    let mut builder = Schema::builder();
    builder.add_text_field(KEY_FIELD, STRING | FAST | STORED);
    builder.add_text_field(META_FIELD, STORED);
    Index::create_in_dir(&older, builder.build()).unwrap();

    assert!(!indexes.exists(set(), range(), 1).await.unwrap());
    assert!(indexes.outdated(set(), range(), 1).await.unwrap());
    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    assert!(indexes.search(set(), range(), 1, all).await.is_err());
    indexes
        .apply(set(), range(), 2, vec![put("k")])
        .await
        .unwrap();
    assert!(!indexes.outdated(set(), range(), 2).await.unwrap());
}

fn described(key: &str, text: &[&str], exact: &[&str]) -> KeyChange {
    let set = |terms: &[&str]| terms.iter().map(|term| term.to_string()).collect();
    KeyChange::Put(IndexedKey {
        terms: Some(MetaTerms {
            text: set(text),
            exact: set(exact),
        }),
        ..match put(key) {
            KeyChange::Put(indexed) => indexed,
            KeyChange::Remove(_) => unreachable!(),
        }
    })
}

fn meta(text: &[&str], exact: &[&str], limit: usize, after: Option<&str>) -> KeyQuery {
    let set = |terms: &[&str]| terms.iter().map(|term| term.to_string()).collect();
    KeyQuery {
        meta: Some(MetaTerms {
            text: set(text),
            exact: set(exact),
        }),
        ..query(
            after.map_or(Bound::Unbounded, Bound::Excluded),
            Bound::Unbounded,
            None,
            limit,
        )
    }
}

// A long text token matches the indexed tokens that start with it, a short one only itself.
#[tokio::test]
async fn metadata_prefixes_match() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let changes = vec![
        described("a/", &["samd00012345"], &["taxid=562"]),
        described("b/", &["samn00000001"], &[]),
        described("c/", &["sa"], &[]),
    ];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let found = |text| meta(&[text], &[], 10, None);
    let page = indexes.search(set(), range(), 1, found("samd")).await;
    assert_eq!(page.unwrap().keys, ["a/"]);
    let page = indexes.search(set(), range(), 1, found("sa")).await;
    assert_eq!(page.unwrap().keys, ["c/"]);
    let exact = meta(&[], &["taxid=56"], 10, None);
    let page = indexes.search(set(), range(), 1, exact).await;
    assert!(page.unwrap().keys.is_empty(), "exact terms stay exact");
}

// Metadata queries match the indexed terms of searchable keys and continue after the last
// hit of a full page.
#[tokio::test]
async fn metadata_terms_match() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let changes = vec![
        described(
            "a/",
            &["escherichia", "coli"],
            &["taxid=511145", "species_taxid=562"],
        ),
        put("a/genomic.fna"),
        described("b/", &["salmonella"], &["taxid=99287"]),
        described(
            "c/",
            &["escherichia", "coli"],
            &["taxid=562", "species_taxid=562"],
        ),
    ];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let search = |query| indexes.search(set(), range(), 1, query);

    let coli = search(meta(&["coli"], &["species_taxid=562"], 10, None))
        .await
        .unwrap();
    assert_eq!(coli.keys, ["a/", "c/"]);
    let exact = search(meta(&[], &["taxid=562"], 10, None)).await.unwrap();
    assert_eq!(exact.keys, ["c/"]);
    // `escherichia` is in two of three folders; a page stops at its limit of hits.
    let first = search(meta(&["escherichia"], &[], 1, None)).await.unwrap();
    assert_eq!(first.keys, ["a/"]);
    assert_eq!(first.last.as_deref(), Some("a/"));
    let rest = search(meta(&["escherichia"], &[], 1, Some("a/")))
        .await
        .unwrap();
    assert_eq!((rest.keys, rest.last), (vec!["c/".to_string()], None));
    // A multiline exact value is one term; its lines never become terms of their own.
    let changes = vec![described("d/", &[], &["note=x\ntaxid=562"])];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let split = search(meta(&[], &["taxid=562"], 10, None)).await.unwrap();
    assert_eq!(split.keys, ["c/"]);
    let whole = search(meta(&[], &["note=x\ntaxid=562"], 10, None))
        .await
        .unwrap();
    assert_eq!(whole.keys, ["d/"]);
    // A key replaced without terms or removed no longer matches.
    let changes = vec![put("a/"), KeyChange::Remove("c/".to_string())];
    indexes.apply(set(), range(), 1, changes).await.unwrap();
    let none = search(meta(&["coli"], &[], 10, None)).await.unwrap();
    assert!(none.keys.is_empty());
}

#[tokio::test]
async fn missing_generation_fails() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    let missing = indexes.search(set(), range(), 7, all.clone()).await;
    assert!(matches!(missing, Err(KeyIndexError::Missing(_))));

    indexes
        .apply(set(), range(), 1, vec![put("k")])
        .await
        .unwrap();
    indexes
        .apply(set(), range(), 2, vec![put("k")])
        .await
        .unwrap();
    indexes.prune(set(), range(), Some(2)).await.unwrap();
    assert!(!indexes.exists(set(), range(), 1).await.unwrap());
    assert!(indexes.exists(set(), range(), 2).await.unwrap());
    indexes.prune(set(), range(), None).await.unwrap();
    assert!(indexes.search(set(), range(), 2, all).await.is_err());
    assert!(
        !dir.path().join(set().to_string()).exists(),
        "no empty set directory"
    );
}

// A full cache drops only idle indexes: one holding or building a writer stays cached.
#[test]
fn eviction_keeps_writers() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = RangeIndexes::new(dir.path());
    let path = |generation| indexes.directory(set(), range(), generation);
    let holding = indexes.open_index(&path(1), true).unwrap();
    let writer = holding
        .index
        .writer_with_num_threads(1, WRITER_BYTES)
        .unwrap();
    *holding.writer.lock().unwrap() = Some(writer);
    let held = Arc::downgrade(&holding.writer);
    drop(holding);
    let building = indexes.open_index(&path(2), true).unwrap();
    let idle = Arc::downgrade(&indexes.open_index(&path(3), true).unwrap().writer);
    let busy = building.writer.lock().unwrap();

    evict_idle(&mut indexes.open.lock().unwrap());

    drop(busy);
    let open = indexes.open.lock().unwrap();
    assert!(open.contains_key(&path(1)) && open.contains_key(&path(2)));
    assert!(!open.contains_key(&path(3)), "an idle index is dropped");
    drop(open);
    let reopened = indexes.open_index(&path(1), true).unwrap();
    assert!(Arc::ptr_eq(&reopened.writer, &held.upgrade().unwrap()));
    assert!(idle.upgrade().is_none());
}

// An idle index a caller still holds stays cached, so no second reader replaces it.
#[test]
fn eviction_keeps_borrowed() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = RangeIndexes::new(dir.path());
    let path = |generation| indexes.directory(set(), range(), generation);
    let held = indexes.open_index(&path(1), true).unwrap();
    drop(indexes.open_index(&path(2), true).unwrap());

    evict_idle(&mut indexes.open.lock().unwrap());

    let open = indexes.open.lock().unwrap();
    assert!(open.contains_key(&path(1)), "a held index stays");
    assert!(
        !open.contains_key(&path(2)),
        "an unheld idle index is dropped"
    );
    drop(open);
    let reopened = indexes.open_index(&path(1), true).unwrap();
    assert!(Arc::ptr_eq(&reopened.writer, &held.writer));
}

// Opens that race a prune never leave the pruned generation in the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prune_drops_opens() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = Arc::new(RangeIndexes::new(dir.path()));
    let all = query(Bound::Unbounded, Bound::Unbounded, None, 10);
    for generation in 1..=20 {
        indexes
            .apply(set(), range(), generation, vec![put("k")])
            .await
            .unwrap();
        let searches: Vec<_> = (0..4)
            .map(|_| {
                let (indexes, all) = (indexes.clone(), all.clone());
                tokio::spawn(async move { indexes.search(set(), range(), generation, all).await })
            })
            .collect();
        indexes.prune(set(), range(), None).await.unwrap();
        for search in searches {
            let _ = search.await.unwrap();
        }
        let pruned = indexes.directory(set(), range(), generation);
        assert!(!indexes.open.lock().unwrap().contains_key(&pruned));
    }
}

// Callers that open one new index at once all get the same cached index.
#[test]
fn concurrent_opens_share() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = RangeIndexes::new(dir.path());
    let path = indexes.directory(set(), range(), 1);
    let barrier = std::sync::Barrier::new(8);
    let opened: Vec<OpenIndex> = std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        for _ in 0..8 {
            tasks.push(scope.spawn(|| {
                barrier.wait();
                indexes.open_index(&path, true).unwrap()
            }));
        }
        tasks.into_iter().map(|task| task.join().unwrap()).collect()
    });
    for index in &opened {
        assert!(Arc::ptr_eq(&index.writer, &opened[0].writer));
    }
    assert_eq!(indexes.open.lock().unwrap().len(), 1);
}
