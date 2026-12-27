//! Tests RO-Crate export for snapshot fencing, identity fences and cached summary freshness.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::list::summary_request;
use super::query::named_crate;
use super::*;
use crate::metadata::api::export::ExportOperation;
use crate::metadata::api::read_types::metadata_read_request;
use crate::metadata::forward::routed::export::ExportWithinOperation;
use crate::metadata::profile::validation::RevalidateOperation;
use crate::metadata::raw_events::RawRevisionState;
use crate::metadata::raw_revision::{PrepareMergedOperation, PrepareRawOperation, RawStateCache};
use aruna_core::metadata::{
    GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord, MetadataBatchSource,
    MetadataCrateRequest, MetadataEffect, MetadataEvent, MetadataGraphPolicy,
    MetadataMergedRevision, MetadataRawRevision, MetadataRequestDurability,
};
use aruna_core::storage_entries::{materialization_status_entry, registry_write_entries};
use aruna_core::testing::batch_payload;
use aruna_runner::driver::drive;

fn raw_request(document_id: Ulid) -> ExportMetadataRequest {
    ExportMetadataRequest {
        document_id,
        auth: None,
        view: RoCrateExportView::Raw,
        limit: None,
        offset: None,
        after: None,
    }
}

async fn seed_raw_document(
    test: &MetadataTest,
    record: &MetadataRegistryRecord,
    payload: MetadataEventPayload,
) {
    seed_policy_docs(test, record.group_id).await;
    for entry in aruna_core::storage_entries::registry_write_entries(record)
        .expect("registry entries encode")
    {
        write_entry(test, entry).await;
    }
    let event = MetadataEventRecord {
        event_id: record.last_event_id,
        record: record.clone(),
        user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        payload,
        occurred_at_ms: 1,
    };
    write_entry(
        test,
        aruna_core::storage_entries::create_event_entry(&event).expect("event entry encodes"),
    )
    .await;
}

#[tokio::test]
async fn raw_export_fenced() {
    // The raw export answers from one read snapshot: a document tombstoned
    // after its registry row was written must no longer export.
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    let authored = MetadataEventPayload::RoCrate {
        jsonld: "{\"@context\":\"https://w3id.org/ro/crate/1.1/context\",\"@graph\":[]}"
            .to_string(),
    };
    seed_raw_document(&test, &record, authored).await;

    let exported = drive(
        ExportOperation::new(TEST_REALM_ID, raw_request(record.document_id)),
        &test.context,
    )
    .await
    .expect("raw export succeeds");
    assert!(matches!(exported, ExportMetadataResult::Raw { .. }));
    let foreign = drive(
        ExportOperation::new(
            RealmId::from_bytes([9u8; 32]),
            raw_request(record.document_id),
        ),
        &test.context,
    )
    .await;
    assert!(matches!(foreign, Err(MetadataApiError::NotFound)));

    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );
    write_entry(
        &test,
        graph_lifecycle_entry(&tombstone).expect("tombstone encodes"),
    )
    .await;

    let fenced = drive(
        ExportOperation::new(TEST_REALM_ID, raw_request(record.document_id)),
        &test.context,
    )
    .await;

    assert!(matches!(fenced, Err(MetadataApiError::NotFound)));
}

// A received change is logged before its document's row names it. Until then the raw view shows
// the text that the readers of the row may read.
#[tokio::test]
async fn raw_follows_row() {
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    let text = |name: &str| {
        format!(
            r#"{{"@context":"https://w3id.org/ro/crate/1.1/context","@graph":[],"name":"{name}"}}"#
        )
    };
    let authored = MetadataEventPayload::RoCrate {
        jsonld: text("open"),
    };
    seed_raw_document(&test, &record, authored).await;
    let mut closed = record.clone();
    closed.public = false;
    closed.updated_at_ms += 1;
    closed.last_event_id = record.last_event_id.increment().expect("a later event");
    let received = MetadataEventRecord {
        event_id: closed.last_event_id,
        record: closed,
        user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        payload: batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: text("secret"),
        }),
        occurred_at_ms: 2,
    };
    let logged = aruna_core::storage_entries::create_event_entry(&received);
    write_entry(&test, logged.expect("event entry encodes")).await;

    let export = ExportOperation::new(TEST_REALM_ID, raw_request(record.document_id));
    let shown = drive(export, &test.context).await.expect("a raw view");
    let ExportMetadataResult::Raw { raw, .. } = shown else {
        panic!("expected the raw view, got {shown:?}");
    };
    assert_eq!(raw.revision.winning_event_id, record.last_event_id);
    assert!(
        !raw.revision.jsonld.contains("secret"),
        "{}",
        raw.revision.jsonld
    );
}

// The entry of a change that opens a document may come before the change. The raw view then shows
// no text from before it.
#[tokio::test]
async fn entry_precedes_open() {
    let test = metadata_test();
    let mut row = public_record(Ulid::generate(), Ulid::generate());
    row.public = false;
    let private = r#"{"@context":"https://w3id.org/ro/crate/1.1/context","@graph":[]}"#;
    let payload = MetadataEventPayload::RoCrate {
        jsonld: private.to_string(),
    };
    seed_raw_document(&test, &row, payload).await;
    row.last_event_id = row.last_event_id.increment().expect("a later event");
    row.updated_at_ms += 1;
    row.public = true;
    for entry in registry_write_entries(&row).expect("registry entries encode") {
        write_entry(&test, entry).await;
    }

    let export = ExportOperation::new(TEST_REALM_ID, raw_request(row.document_id));
    let shown = drive(export, &test.context).await;
    assert!(
        matches!(shown, Err(MetadataApiError::ServiceUnavailable)),
        "{shown:?}"
    );
}

// A caller who may read the entry has that revision judged, and none that came after it.
#[tokio::test]
async fn judges_named_revision() {
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    let text = |name: &str| {
        let graph_iri = &record.graph_iri;
        format!(
            r#"{{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
                {{"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                  "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
                  "about": {{"@id": "{graph_iri}"}}}},
                {{"@id": "{graph_iri}", "@type": "Dataset", "name": "{name}",
                  "description": "A revision", "datePublished": "2026-12-24",
                  "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
        )
    };
    let authored = MetadataEventPayload::RoCrate {
        jsonld: text("open"),
    };
    seed_raw_document(&test, &record, authored).await;
    let judged = drive(
        RevalidateOperation::new(None, record.clone()),
        &test.context,
    );
    let judged = judged.await.expect("the named revision is judged");
    assert_eq!(judged.dataset_revision, record.last_event_id);

    let mut closed = record.clone();
    closed.public = false;
    closed.updated_at_ms += 1;
    closed.last_event_id = record.last_event_id.increment().expect("a later event");
    let received = MetadataEventRecord {
        event_id: closed.last_event_id,
        record: closed,
        user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        payload: batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: text("secret"),
        }),
        occurred_at_ms: 2,
    };
    let logged = aruna_core::storage_entries::create_event_entry(&received);
    write_entry(&test, logged.expect("event entry encodes")).await;
    let later = drive(RevalidateOperation::new(None, record), &test.context).await;
    let Err(MetadataError::Backend(reason)) = later else {
        panic!("judged a later revision: {later:?}");
    };
    assert!(reason.contains("revision changed"), "{reason}");
}

// A row from before holds the last text that fitted beside the joined one of an opening that broke
// its Profile. Whoever that opening let in reads the joined text, and never the one before it.
#[tokio::test]
async fn older_text_hidden() {
    for open_before in [false, true] {
        let test = metadata_test();
        let mut row = public_record(Ulid::generate(), Ulid::generate());
        row.public = open_before;
        let written = |row: &MetadataRegistryRecord, name: &str| match named_crate(row, name) {
            MetadataEffect::ApplyRoCrate { request } => request,
            other => panic!("expected a crate, got {other:?}"),
        };
        let event = |row: &MetadataRegistryRecord, payload| MetadataEventRecord {
            event_id: row.last_event_id,
            record: row.clone(),
            user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
            node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
            payload,
            occurred_at_ms: 1,
        };
        let payload = MetadataEventPayload::RoCrate {
            jsonld: written(&row, "Before").jsonld,
        };
        seed_raw_document(&test, &row, payload.clone()).await;
        let cache = RawStateCache::default();
        let valid = PrepareRawOperation::new(event(&row, payload), cache.clone());
        let valid = drive(valid, &test.context).await.expect("a raw state");
        assert_eq!(
            valid.state_write, None,
            "the log holds the text of a create"
        );

        row.last_event_id = row.last_event_id.increment().expect("a later event");
        row.updated_at_ms += 1;
        row.public = true;
        let request = written(&row, "After");
        let payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: request.jsonld.clone(),
        });
        seed_raw_document(&test, &row, payload.clone()).await;
        let opening = event(&row, payload);
        let broken = PrepareMergedOperation::new(opening.clone(), request.jsonld.clone(), cache);
        let broken = drive(broken, &test.context).await.expect("a raw state");
        let (space, key, value) = broken.state_write.expect("a state row");
        let mut state: RawRevisionState = postcard::from_bytes(&value).unwrap();
        state.revision = valid.revision.map(|before| MetadataRawRevision {
            merged: Some(MetadataMergedRevision {
                jsonld: request.jsonld.clone(),
                findings: 1,
            }),
            ..before
        });
        let value = postcard::to_allocvec(&state).unwrap();
        write_entry(&test, (space, key, value.into())).await;
        let graph = test.context.graph_handle.as_ref().expect("graph store");
        graph.run(MetadataEffect::ApplyRoCrate { request }).await;
        let mut status = MaterializationStatusRecord::pending(&opening, 1);
        status.state = MaterializationState::Materialized;
        let status = materialization_status_entry(&status).expect("status encodes");
        write_entry(&test, status).await;

        let shown = export_view(&test, row.document_id, RoCrateExportView::Raw).await;
        let Ok(ExportMetadataResult::Raw { raw, .. }) = shown else {
            panic!("expected the raw view, got {shown:?}");
        };
        let shows = |name| raw.revision.jsonld.contains(name);
        assert_eq!((shows("Before"), shows("After")), (false, true));
        assert_eq!(raw.revision.merged.map(|note| note.findings), Some(1));
    }
}

#[tokio::test]
async fn raw_renders_scaffold() {
    // A document created from fields has no raw revision: its raw view waits for the graph like
    // the projected views, then answers the crate the full view exports.
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    let fields = MetadataEventPayload::Scaffold {
        name: "Scaffold".to_string(),
        description: "Created from fields".to_string(),
        date_published: "2026-01-01".to_string(),
        license: None,
    };
    seed_raw_document(&test, &record, fields).await;
    let mut status = MaterializationStatusRecord {
        document_id: record.document_id,
        event_id: record.last_event_id,
        graph_iri: record.graph_iri.clone(),
        context_digest: None,
        dataset_digest: None,
        state: MaterializationState::Pending,
        attempts: 0,
        failures: 0,
        last_error: None,
        updated_at_ms: 1,
    };
    write_entry(
        &test,
        materialization_status_entry(&status).expect("status encodes"),
    )
    .await;
    let pending = export_view(&test, record.document_id, RoCrateExportView::Raw).await;
    assert_eq!(pending, Err(MetadataApiError::ServiceUnavailable));

    let graph = test.context.graph_handle.as_ref().expect("graph store");
    let create = MetadataEffect::CreateCrate {
        request: Box::new(MetadataCrateRequest {
            graph_iri: record.graph_iri.clone(),
            name: "Scaffold".to_string(),
            description: "Created from fields".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
            policy: MetadataGraphPolicy {
                public: true,
                permission_paths: Vec::new(),
            },
            durability: MetadataRequestDurability::WalAlreadyDurable,
            deterministic_actor: None,
        }),
    };
    assert!(!matches!(
        graph.run(create).await,
        MetadataEvent::Error { .. }
    ));
    status.state = MaterializationState::Materialized;
    write_entry(
        &test,
        materialization_status_entry(&status).expect("status encodes"),
    )
    .await;

    let full = export_view(&test, record.document_id, RoCrateExportView::Full).await;
    let Ok(ExportMetadataResult::Full { jsonld, .. }) = full else {
        panic!("the full view exports: {full:?}");
    };
    let rendered = export_view(&test, record.document_id, RoCrateExportView::Raw).await;
    let Ok(ExportMetadataResult::Raw {
        record: answered,
        raw,
        dataset_digest,
    }) = rendered
    else {
        panic!("the raw view renders the graph: {rendered:?}");
    };
    assert_eq!(answered, record);
    assert_eq!(raw.revision.jsonld, jsonld);
    assert_eq!(raw.revision.winning_event_id, record.last_event_id);
    assert_eq!(raw.revision.merged, None);
    assert_eq!(raw.projection_state, MaterializationState::Materialized);
    assert_eq!(raw.projected_event_id, Some(record.last_event_id));
    assert_eq!(dataset_digest, raw.revision.dataset_digest);
}

#[tokio::test]
async fn raw_needs_copy() {
    // A node that holds only the registry row of a document, and none of its events, has no
    // copy to show. Asked directly its raw view is not found; as a holder of a routed read it
    // is only unavailable, so it does not contradict a holder that has the copy.
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    seed_policy_docs(&test, record.group_id).await;
    for entry in aruna_core::storage_entries::registry_write_entries(&record)
        .expect("registry entries encode")
    {
        write_entry(&test, entry).await;
    }
    let absent = export_view(&test, record.document_id, RoCrateExportView::Raw).await;
    assert_eq!(absent, Err(MetadataApiError::NotFound));
    let routed = ExportOperation::new(TEST_REALM_ID, raw_request(record.document_id)).routed();
    assert_eq!(
        drive(routed, &test.context).await,
        Err(MetadataApiError::ServiceUnavailable)
    );
    // A node's own part of a routed read and its answer to another node both run this wrapper.
    let within =
        ExportWithinOperation::new(TEST_REALM_ID, raw_request(record.document_id), u64::MAX);
    assert_eq!(
        drive(within, &test.context).await,
        Err(MetadataApiError::ServiceUnavailable)
    );
}

async fn export_view(
    test: &MetadataTest,
    document_id: Ulid,
    view: RoCrateExportView,
) -> Result<ExportMetadataResult, MetadataApiError> {
    let mut request = raw_request(document_id);
    request.view = view;
    drive(ExportOperation::new(TEST_REALM_ID, request), &test.context).await
}

#[test]
fn metadata_read_operation() {
    let request = metadata_read_request("/realm/g/group/meta/document", None);
    assert_eq!(request.operation, "metadata.read");
}

#[test]
fn raw_identity_fence() {
    let record = public_record(Ulid::generate(), Ulid::generate());
    assert!(raw_identity_matches(
        &record,
        TEST_REALM_ID,
        record.document_id
    ));
    assert!(!raw_identity_matches(
        &record,
        RealmId::from_bytes([8; 32]),
        record.document_id
    ));
    assert!(!raw_identity_matches(
        &record,
        TEST_REALM_ID,
        Ulid::generate()
    ));
}

#[tokio::test]
async fn pending_summary_listed() {
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    write_pending_marker(&test, &record).await;

    let result = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            summary_request(record.group_id, true),
        ),
        &test.context,
    )
    .await
    .expect("summary listing succeeds");
    assert_eq!(result.documents.len(), 1);
    assert_eq!(result.documents[0].record.document_id, record.document_id);
    assert!(result.documents[0].rocrate_summary_jsonld.is_none());

    let plain = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            summary_request(record.group_id, false),
        ),
        &test.context,
    )
    .await
    .expect("plain listing succeeds");
    assert!(plain.documents.is_empty());
}

pub(super) async fn seed_registry(test: &MetadataTest, record: &MetadataRegistryRecord) {
    seed_policy_docs(test, record.group_id).await;
    let entries = aruna_core::storage_entries::registry_write_entries(record);
    let entries = entries.expect("registry entries encode");
    aruna_runner::testing::write_entries(&test.context.storage_handle, entries).await;
}

// Policy loading fails closed without realm config and group documents.
pub(super) async fn seed_policy_docs(test: &MetadataTest, group_id: GroupId) {
    let owner = UserId::nil(TEST_REALM_ID);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        user_id: owner,
        realm_id: TEST_REALM_ID,
    };
    let config = RealmConfigDocument::default_for_realm(TEST_REALM_ID, Vec::new());
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(TEST_REALM_ID);
    let group_auth = GroupAuthorizationDocument::default_group_doc(owner, TEST_REALM_ID, group_id);
    let group = Group {
        display_name: "policy-fixture".to_string(),
        group_id,
        realm_id: TEST_REALM_ID,
        roles: group_auth.roles.keys().copied().collect(),
        owner,
    };
    let writes = [
        (
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            ByteView::from(*TEST_REALM_ID.as_bytes()),
            config.to_bytes(&actor).expect("config serializes"),
        ),
        (
            AUTH_KEYSPACE,
            ByteView::from(*TEST_REALM_ID.as_bytes()),
            realm_auth.to_bytes(&actor).expect("realm auth serializes"),
        ),
        (
            AUTH_KEYSPACE,
            ByteView::from(group_id.to_bytes().to_vec()),
            group_auth.to_bytes(&actor).expect("group auth serializes"),
        ),
        (
            GROUP_KEYSPACE,
            ByteView::from(group_id.to_bytes().to_vec()),
            group.to_bytes(&actor).expect("group serializes"),
        ),
    ];
    for (key_space, key, value) in writes {
        let existing = test
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space,
                key: key.clone(),
                txn_id: None,
            })
            .await;
        if matches!(
            existing,
            Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
        ) {
            continue;
        }
        let event = test
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key,
                value: ByteView::from(value),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            event,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }
}

pub(super) async fn write_pending_marker(test: &MetadataTest, record: &MetadataRegistryRecord) {
    seed_policy_docs(test, record.group_id).await;
    let event = MetadataEventRecord {
        event_id: record.last_event_id,
        record: record.clone(),
        user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        payload: MetadataEventPayload::Scaffold {
            name: "Pending".to_string(),
            description: "Projection in flight".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
        },
        occurred_at_ms: 1,
    };
    for (key_space, key, value) in create_projection_entries(&event).expect("event encodes") {
        match test
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id: None,
            })
            .await
        {
            Event::Storage(StorageEvent::WriteResult { .. }) => {}
            other => panic!("unexpected write event: {other:?}"),
        }
    }
}

pub(super) async fn write_entry(test: &MetadataTest, entry: (&'static str, ByteView, ByteView)) {
    let (key_space, key, value) = entry;
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }
}
