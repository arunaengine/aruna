//! Drives the deleted-graph sweep and the read scope through their answers without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::api::access::tests::{access_for, realm};
use crate::tests::calls::{child, runs_child};
use aruna_core::events::Event;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Value;
use ulid::Ulid;

pub(crate) fn record(seed: u64) -> MetadataRegistryRecord {
    let document_id = Ulid::from_parts(seed, 1);
    MetadataRegistryRecord {
        realm_id: realm(),
        group_id: Ulid::from_parts(2, 2),
        document_id,
        document_path: format!("datasets/{seed}"),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: format!("/{}/g/{}/datasets/{seed}", realm(), Ulid::from_parts(2, 2)),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: document_id,
        last_event_id: document_id,
    }
}

pub(crate) fn answer(event: MetadataEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Metadata(event)))
}

fn tombstone(record: &MetadataRegistryRecord) -> (Key, Value) {
    let lifecycle = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        1,
    );
    (
        Key::from(vec![1]),
        Value::from(postcard::to_allocvec(&lifecycle).unwrap()),
    )
}

#[test]
fn sweep_collects_deleted() {
    let mut sweep = DeletedGraphsOperation::new();
    assert!(matches!(sweep.first(), Ok(Next::Call(IoCall::Page { .. }))));
    let page = IoResult::Page {
        rows: vec![tombstone(&record(1))],
        next: None,
    };
    let deleted = HashSet::from([record(1).graph_iri]);
    assert_eq!(sweep.next(page), Ok(Next::Done((deleted, 1))));
}

#[test]
fn scope_drops_deleted() {
    let records = [record(1), record(2), record(3)];
    let filter = [records[0].graph_iri.clone(), records[1].graph_iri.clone()];
    let mut scope = ReadScopeOperation::new(
        (realm(), None),
        &records,
        (Some(filter.as_slice()), None),
        None,
    );
    let generation = Effect::Metadata(MetadataEffect::CacheGeneration);
    assert_eq!(
        scope.first(),
        Ok(Next::Call(IoCall::Effect(Box::new(generation))))
    );
    let swept = scope.next(answer(MetadataEvent::CacheGeneration { generation: 3 }));
    assert!(runs_child(swept));
    let deleted = HashSet::from([records[0].graph_iri.clone()]);
    let refresh = MetadataEffect::RefreshLifecycle {
        lifecycle: vec![
            (records[0].graph_iri.clone(), true),
            (records[1].graph_iri.clone(), false),
        ],
        generation: 3,
    };
    let refreshed = scope.next(child(Ok::<_, MetadataError>((deleted, 1u64))));
    assert_eq!(
        refreshed,
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Metadata(
            refresh
        )))))
    );
    let stored = answer(MetadataEvent::RegistryStored { accepted: true });
    assert!(runs_child(scope.next(stored)));
    let access = access_for(&records[..2], None);
    let visible = scope.next(child(Ok::<_, MetadataApiError>(access)));
    let expected = VisibleRecords {
        records: vec![records[1].clone()],
        readable_groups: 0,
    };
    assert_eq!(visible, Ok(Next::Done(expected)));
}

// Only graphs that changed since are read again, and only what decides who reads them counts.
#[test]
fn recheck_reads_changed() {
    let changes = |moved, graph_iris| answer(MetadataEvent::ChangedGraphs { moved, graph_iris });
    let changed = |graph_iris| changes(false, graph_iris);
    let begun = || {
        let mut recheck = RecheckScopeOperation::new(vec![record(1), record(2)], 7);
        let asked = MetadataEffect::ChangedGraphs {
            graph_iris: vec![record(1).graph_iri, record(2).graph_iri],
            since: 7,
        };
        let asked = IoCall::from(Effect::Metadata(asked));
        assert_eq!(recheck.first(), Ok(Next::Call(asked)));
        recheck
    };
    assert_eq!(begun().next(changed(Vec::new())), Ok(Next::Done(true)));
    assert_eq!(
        begun().next(changes(true, Vec::new())),
        Ok(Next::Done(false))
    );

    let row = |record: &MetadataRegistryRecord| Some(postcard::to_allocvec(record).unwrap().into());
    let tombstone = || {
        let record = record(2);
        let ids = (record.realm_id, record.group_id, record.document_id);
        let deleted = GraphLifecycleRecord::deleted(record.graph_iri, ids.0, ids.1, ids.2, 1);
        Some(postcard::to_allocvec(&deleted).unwrap().into())
    };
    let edited = |change: fn(&mut MetadataRegistryRecord)| {
        let mut record = record(2);
        change(&mut record);
        row(&record)
    };
    let cases = [
        (row(&record(2)), None, true),
        (edited(|record| record.updated_at_ms += 1), None, true),
        (edited(|record| record.public = !record.public), None, false),
        (
            edited(|record| record.permission_path.push('x')),
            None,
            false,
        ),
        (edited(|record| record.document_path.push('x')), None, false),
        (row(&record(2)), tombstone(), false),
        (None, None, false),
    ];
    let lasting = [true, false].into_iter().cycle();
    for ((stored, lifecycle, stands), lasting) in cases.into_iter().zip(lasting) {
        let mut recheck = begun();
        let read = recheck.next(changed(vec![record(2).graph_iri]));
        assert!(matches!(&read, Ok(Next::Call(IoCall::Read(rows))) if rows.len() == 2));
        let answered = recheck.next(IoResult::Values(vec![stored, lifecycle]));
        if !stands {
            assert_eq!(answered, Ok(Next::Done(false)));
            continue;
        }
        // The rows may show the state after two changes, so the read asks once more.
        let asked = MetadataEffect::ChangedGraphs {
            graph_iris: vec![record(2).graph_iri],
            since: 7,
        };
        let asked = IoCall::from(Effect::Metadata(asked));
        assert_eq!(answered, Ok(Next::Call(asked)));
        let moved = recheck.next(changes(!lasting, vec![record(2).graph_iri]));
        assert_eq!(moved, Ok(Next::Done(lasting)));
    }
}
