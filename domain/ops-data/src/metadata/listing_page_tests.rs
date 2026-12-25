//! Walks over stored records in both orders, with waiting changes, path claims and counts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::MetadataListOrder::{Created, Recent};
use super::*;
use crate::metadata::path_claims::PathClaimsOperation;
use aruna_core::metadata::{MetadataBatchSource, MetadataEventPayload};
use aruna_core::storage_entries::{
    create_projection_entries, pending_projection_entry, registry_delete_entries,
    registry_write_entries, stale_index_deletes,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::testing::batch_payload;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::write_entries;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;

const REALM: RealmId = RealmId([1; 32]);

fn group(seed: u64) -> GroupId {
    Ulid::from_parts(seed, 1)
}

fn record(group_id: GroupId, document: u64, updated_at_ms: u64) -> MetadataRegistryRecord {
    let document_id = Ulid::from_parts(document, 3);
    let event_id = Ulid::from_parts(document, 5);
    let document_path = format!("datasets/{document}");
    MetadataRegistryRecord {
        realm_id: REALM,
        group_id,
        document_id,
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &REALM,
            group_id,
            &document_path,
            document_id,
        ),
        document_path,
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms,
        establishing_event_id: event_id,
        last_event_id: event_id,
    }
}

fn event(record: &MetadataRegistryRecord, payload: MetadataEventPayload) -> MetadataEventRecord {
    MetadataEventRecord {
        event_id: record.last_event_id,
        user_id: UserId::nil(REALM),
        node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
        payload,
        occurred_at_ms: record.updated_at_ms,
        record: record.clone(),
    }
}

fn crate_payload() -> MetadataEventPayload {
    MetadataEventPayload::RoCrate {
        jsonld: "{}".to_string(),
    }
}

/// An update of `record` at a later time, as an event that waits for its projection.
fn update(record: &MetadataRegistryRecord, updated_at_ms: u64) -> MetadataEventRecord {
    let changed = MetadataRegistryRecord {
        updated_at_ms,
        last_event_id: Ulid::from_parts(updated_at_ms, 9),
        ..record.clone()
    };
    event(
        &changed,
        MetadataEventPayload::Checkpoint { snapshot: None },
    )
}

struct Store {
    storage: StorageHandle,
    context: DriverContext,
}

impl Store {
    async fn new(records: &[MetadataRegistryRecord]) -> Self {
        let storage = MemoryStorage::open();
        let context = DriverContext::storage_only(storage.clone());
        let store = Self { storage, context };
        for record in records {
            store.write(registry_write_entries(record).unwrap()).await;
        }
        store
    }

    async fn write(&self, entries: Vec<(KeySpace, Key, Value)>) {
        write_entries(&self.storage, entries).await;
    }

    async fn delete(&self, deletes: Vec<(KeySpace, Key)>) {
        let delete = StorageEffect::BatchDelete {
            deletes,
            txn_id: None,
        };
        self.storage.send_storage_effect(delete).await;
    }

    /// Keeps the event of an update waiting.
    async fn wait(&self, event: &MetadataEventRecord) {
        let mut entries = aruna_core::storage_entries::logged_event_entries(event).unwrap();
        entries.push(pending_projection_entry(event));
        self.write(entries).await;
    }

    async fn page(&self, walk: RecordWalk, limit: usize) -> RecordPage {
        let page = RecordPageOperation::new(walk, limit);
        drive(page, &self.context).await.expect("the page is read")
    }

    /// The whole walk in steps of `limit` rows.
    async fn walk(&self, mut walk: RecordWalk, limit: usize) -> Vec<u64> {
        let mut seen = Vec::new();
        loop {
            let page = self.page(walk.clone(), limit).await;
            seen.extend(times(&page.records));
            let Some(end) = page.end else {
                return seen;
            };
            assert_ne!(walk.after, Some(end), "every step gets on");
            walk.after = Some(end);
        }
    }

    async fn claims(&self, claims: PathClaimsOperation) -> Option<Vec<u64>> {
        let claims = drive(claims, &self.context).await;
        claims
            .expect("the claims are read")
            .map(|found| times(&found))
    }
}

fn times(records: &[MetadataRegistryRecord]) -> Vec<u64> {
    let ids = records.iter().map(|record| record.document_id);
    ids.map(|id| id.timestamp_ms()).collect()
}

fn walk(order: MetadataListOrder, group_id: Option<GroupId>) -> RecordWalk {
    RecordWalk {
        group_id,
        order,
        after: None,
        pending: true,
    }
}

// Every step size gives the same records in the same order, each once.
#[tokio::test]
async fn walks_in_order() {
    let records = [
        record(group(1), 1, 50),
        record(group(2), 2, 40),
        record(group(1), 3, 40),
        record(group(1), 4, 60),
        record(group(2), 5, 10),
    ];
    let store = Store::new(&records).await;
    let cases = [
        (walk(Created, None), vec![1, 2, 3, 4, 5]),
        (walk(Created, Some(group(1))), vec![1, 3, 4]),
        // Equal times are ordered by the larger document id first.
        (walk(Recent, None), vec![4, 1, 3, 2, 5]),
        (walk(Recent, Some(group(2))), vec![2, 5]),
        (walk(Recent, Some(group(3))), vec![]),
    ];
    for (walk, expected) in cases {
        for limit in [1, 2, 3, 100] {
            assert_eq!(store.walk(walk.clone(), limit).await, expected, "{walk:?}");
        }
    }
}

// A change of a record leaves no second place in an index, even if its old rows are still there,
// and an old row between two records does not end the walk.
#[tokio::test]
async fn moved_record_once() {
    let old = record(group(1), 1, 60);
    let new = MetadataRegistryRecord {
        updated_at_ms: 90,
        document_path: "datasets/renamed".to_string(),
        ..old.clone()
    };
    let store = Store::new(&[old.clone(), record(group(1), 2, 50)]).await;
    store.write(registry_write_entries(&new).unwrap()).await;
    for _ in 0..2 {
        for group_id in [None, Some(group(1))] {
            assert_eq!(store.walk(walk(Recent, group_id), 1).await, vec![1, 2]);
        }
        let at_old = PathClaimsOperation::new(group(1), &old.document_path);
        assert_eq!(store.claims(at_old).await, Some(vec![]));
        let at_new = PathClaimsOperation::new(group(1), &new.document_path);
        assert_eq!(store.claims(at_new).await, Some(vec![1]));
        store.delete(stale_index_deletes(&old, &new)).await;
    }
    store.delete(registry_delete_entries(&new)).await;
    assert_eq!(store.walk(walk(Recent, None), 5).await, vec![2]);
}

// The latest documents of any number of groups come from one scan and one read of their records.
#[test]
fn groups_share_scan() {
    let records: Vec<_> = (1..=50).map(|id| record(group(id), id, id)).collect();
    let mut newest: Vec<_> = records.iter().rev().collect();
    newest.truncate(20);
    let mut page = RecordPageOperation::new(
        RecordWalk {
            pending: false,
            ..walk(Recent, None)
        },
        20,
    );
    let start = IterStart::Before(recent_index_key(u64::MAX, LAST_DOCUMENT));
    let first = scan(RECENT_INDEX_KEYSPACE, None, Some(start), 20);
    assert_eq!(page.first(), Ok(Next::Call(first)));
    let row = |record: &&MetadataRegistryRecord| {
        let key = recent_index_key(record.updated_at_ms, record.document_id);
        (key, Value::from(Vec::new()))
    };
    let rows = IoResult::Page {
        rows: newest.iter().map(row).collect(),
        next: Some(recent_index_key(30, LAST_DOCUMENT)),
    };
    let reads = (newest.iter())
        .map(|record| {
            (
                DOCUMENT_INDEX_KEYSPACE,
                metadata_document_key(record.document_id),
            )
        })
        .collect();
    assert_eq!(page.next(rows), Ok(Next::Call(IoCall::Read(reads))));
    assert_eq!(
        page.page.end,
        newest.last().map(|record| position_of(record))
    );
}

// While a caller turns the pages, documents of many groups change, go and come. Each one that
// stays as it is comes exactly once, and none comes twice, also behind a cursor whose row is gone.
#[tokio::test]
async fn cursor_outlives_changes() {
    for limit in [1, 2, 5] {
        let records: Vec<_> = (1..=30)
            .map(|id| record(group(id % 7), id, id * 10))
            .collect();
        let store = Store::new(&records).await;
        let (mut seen, mut changed) = (Vec::new(), Vec::new());
        let mut walk = walk(Recent, None);
        for turn in 0.. {
            let page = store.page(walk.clone(), limit).await;
            seen.extend(times(&page.records));
            let Some(end) = page.end else { break };
            walk.after = Some(end);
            // The document of the cursor goes or changes, and so does one still to come.
            let at = end.1.timestamp_ms();
            for id in [Some(at), at.checked_sub(3 + limit as u64)] {
                let Some(old) = records.iter().find(|old| {
                    Some(old.document_id.timestamp_ms()) == id && !changed.contains(&id.unwrap())
                }) else {
                    continue;
                };
                changed.push(old.document_id.timestamp_ms());
                if turn % 2 == 0 {
                    store.delete(registry_delete_entries(old)).await;
                    continue;
                }
                let new = MetadataRegistryRecord {
                    updated_at_ms: 1_000 + turn,
                    ..old.clone()
                };
                store.delete(stale_index_deletes(old, &new)).await;
                store.write(registry_write_entries(&new).unwrap()).await;
            }
            let created = record(group(turn), 100 + turn, 2_000 + turn);
            store.write(registry_write_entries(&created).unwrap()).await;
        }
        let once: std::collections::BTreeSet<_> = seen.iter().copied().collect();
        assert_eq!(once.len(), seen.len(), "none twice: {seen:?}");
        assert!(changed.len() > 5);
        let mut steady = (1..=30).filter(|id| !changed.contains(id));
        assert!(
            steady.all(|id| once.contains(&id)),
            "none missing: {seen:?}"
        );
    }
}

// Creates and updates that wait for their projection are listed at the place they will have, a
// waiting document once, and an update without its record not at all.
#[tokio::test]
async fn waiting_changes_join() {
    let first = record(group(1), 1, 10);
    let store = Store::new(&[first.clone(), record(group(1), 3, 30)]).await;
    let created = record(group(1), 2, 20);
    store
        .write(create_projection_entries(&event(&created, crate_payload())).unwrap())
        .await;
    store.wait(&update(&first, 40)).await;
    store.wait(&update(&record(group(1), 9, 1), 99)).await;
    for limit in [1, 2, 100] {
        assert_eq!(store.walk(walk(Created, None), limit).await, vec![1, 2, 3]);
        assert_eq!(store.walk(walk(Recent, None), limit).await, vec![1, 3, 2]);
        let mut settled = walk(Created, None);
        settled.pending = false;
        assert_eq!(store.walk(settled, limit).await, vec![1, 3]);
    }
    let elsewhere = store.walk(walk(Created, Some(group(2))), 5).await;
    assert_eq!(elsewhere, Vec::<u64>::new());
}

// More waiting creates than one step looks at are still all listed in creation order.
#[tokio::test]
async fn many_waiting_creates() {
    let store = Store::new(&[record(group(1), 5_000, 1)]).await;
    let total = PENDING_BUDGET as u64 + 20;
    let mut entries = Vec::new();
    for document in 1..=total {
        let waiting = event(&record(group(1), document, document), crate_payload());
        entries.extend(create_projection_entries(&waiting).unwrap());
    }
    store.write(entries).await;
    let mut expected: Vec<_> = (1..=total).collect();
    expected.push(5_000);
    assert_eq!(store.walk(walk(Created, None), 100).await, expected);
}

// Pending markers of one document split across the budget must all apply before it is listed.
#[tokio::test]
async fn split_markers_complete() {
    let store = Store::new(&[]).await;
    let boundary = PENDING_BUDGET as u64;
    let mut entries = Vec::new();
    for doc in 1..boundary {
        let waiting = event(&record(group(1), doc, doc), crate_payload());
        entries.extend(create_projection_entries(&waiting).unwrap());
    }
    let split = record(group(1), boundary, boundary);
    entries.extend(create_projection_entries(&event(&split, crate_payload())).unwrap());
    let mut closed = update(&split, 9_000);
    closed.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    });
    closed.record.public = false;
    entries.extend(aruna_core::storage_entries::logged_event_entries(&closed).unwrap());
    entries.push(pending_projection_entry(&closed));
    store.write(entries).await;

    let mut listed = Vec::new();
    let mut state = walk(Created, None);
    loop {
        let page = store.page(state.clone(), 600).await;
        listed.extend(page.records);
        let Some(end) = page.end else { break };
        state.after = Some(end);
    }
    assert_eq!(times(&listed), (1..=boundary).collect::<Vec<_>>());
    let last = listed.last().expect("the boundary document is listed");
    assert_eq!(last.updated_at_ms, 9_000);
    assert!(!last.public);

    // One document with more waiting markers than one budget still gets its final state, and
    // waiting documents behind it are not skipped.
    let single = Store::new(&[]).await;
    let first = record(group(1), 1, 1);
    let mut rows = create_projection_entries(&event(&first, crate_payload())).unwrap();
    let final_ms = boundary + 2;
    for at in 2..=final_ms {
        let step = update(&first, at);
        rows.extend(aruna_core::storage_entries::logged_event_entries(&step).unwrap());
        rows.push(pending_projection_entry(&step));
    }
    let behind = event(&record(group(1), 2, 10), crate_payload());
    rows.extend(create_projection_entries(&behind).unwrap());
    single.write(rows).await;

    let mut found = Vec::new();
    let mut state = walk(Created, None);
    loop {
        let page = single.page(state.clone(), 100).await;
        found.extend(page.records);
        let Some(end) = page.end else { break };
        state.after = Some(end);
    }
    assert_eq!(times(&found), vec![1, 2]);
    assert_eq!(found[0].updated_at_ms, final_ms);
}

// An update that is not in the registry yet changes a listed document as its row will do: it
// closes the document at once, but opens it only with its graph.
#[test]
fn pending_holds_readers() {
    let mut row = record(group(1), 1, 10);
    row.last_event_id = Ulid::from_parts(10, 1);
    for (before, after) in [(true, false), (false, true), (true, true)] {
        row.public = before;
        let mut waiting = update(&row, 20);
        waiting.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        waiting.record.public = after;
        let listed = changed(Some(row.clone()), &waiting).unwrap();
        assert_eq!(listed.last_event_id, waiting.event_id);
        assert_eq!(listed.public, before && after);
    }
    assert_eq!(changed(None, &update(&row, 20)), None);
    let late = update(&row, 5);
    let listed = changed(Some(row.clone()), &late);
    assert_eq!(listed, Some(row), "an older event changes nothing");
}

// A path finds the documents that claim it from the moment their create is accepted, and a
// prefix finds what is below it, never a part of a name.
#[tokio::test]
async fn claims_by_path() {
    let at = |seed: u64, document: u64, path: &str| MetadataRegistryRecord {
        document_path: path.to_string(),
        ..record(group(seed), document, document)
    };
    let store = Store::new(&[
        at(1, 1, "profiles/a"),
        at(1, 2, "profiles/a"),
        at(1, 3, "profiles/a/b"),
        at(1, 4, "profilesx"),
        at(2, 5, "profiles/a"),
        at(3, 6, "datasets/c"),
    ])
    .await;
    let waiting = event(&at(1, 7, "profiles/a"), crate_payload());
    store
        .write(create_projection_entries(&waiting).unwrap())
        .await;
    let exact = PathClaimsOperation::new(group(1), "profiles/a");
    assert_eq!(store.claims(exact).await, Some(vec![1, 2, 7]));
    let below = |group_id, limit| PathClaimsOperation::below(group_id, "profiles/", limit);
    let one = store.claims(below(Some(group(1)), 10)).await;
    assert_eq!(one, Some(vec![1, 2, 3, 7]));
    let all = store.claims(below(None, 10)).await;
    assert_eq!(all, Some(vec![1, 2, 3, 5, 7]));
    assert_eq!(store.claims(below(None, 4)).await, None, "too many");
    // A claim whose create was dropped names nothing.
    let marker = pending_projection_key(waiting.record.document_id, waiting.event_id);
    store
        .delete(vec![(PENDING_PROJECTION_KEYSPACE, marker)])
        .await;
    let exact = PathClaimsOperation::new(group(1), "profiles/a");
    assert_eq!(store.claims(exact).await, Some(vec![1, 2]));
}

// The deletions of the records are read in batches, and a walk goes on behind the first batch.
#[tokio::test]
async fn lifecycle_batches_continue() {
    let rows: Vec<_> = (1..=1_025).map(|id| record(group(1), id, id)).collect();
    let store = Store::new(&rows).await;
    let claims = PathClaimsOperation::below(Some(group(1)), "datasets", 2_048);
    let mut scan = walk(Created, Some(group(1)));
    scan.pending = false;

    let found = drive(claims, &store.context).await;
    let page = drive(RecordPageOperation::new(scan, 2_048), &store.context).await;

    assert_eq!(found.unwrap().unwrap().len(), rows.len());
    assert_eq!(page.unwrap().records, rows);
}
