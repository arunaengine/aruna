//! Tests metadata create and delete plus event replay and projection repair on one node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use aruna::tasks::incoming::restore::start_task_queues;
use aruna_clock::testing::poll_until;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::document_apply::PlacementOutcome;
use aruna_core::document_apply::registry::RegistryUpsertPlan;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE, EVENT_LOG_KEYSPACE,
    GROUP_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE,
    METADATA_HOLDERS_KEYSPACE, METADATA_INDEX_KEYSPACE, PENDING_PROJECTION_KEYSPACE,
    REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::{
    DeadLetterRecord, EVENT_LIMIT, GraphLifecycleRecord, MaterializationState,
    MaterializationStatusRecord, MetadataBatchSource, MetadataEffect, MetadataEvent,
    MetadataEventPayload, MetadataEventRecord, MetadataMaterializationRecord, MetadataQuadOp,
    MetadataQueryResults, RAW_BYTES_LIMIT,
};
use aruna_core::operation::Operation;
use aruna_core::placement::resolver::{
    PlacementResolutionContext, strategy_for_target, subject_bytes,
};
use aruna_core::placement::{choose_origin_bucket, resolve_shard_holders};
use aruna_core::row_plan::PlanOperation;
use aruna_core::storage_entries::{
    create_event_entry, create_projection_entries, dead_letter_entry, document_job_entry,
    document_job_key, event_log_prefix, graph_lifecycle_entry, materialization_job_entry,
    materialization_status_key, metadata_document_key, metadata_registry_key,
    pending_projection_key, registry_write_entries,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{NodePlacementEntry, PlacementRef};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::StructuredId;
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::export::SummaryOperation;
use aruna_ops_data::metadata::api::export_types::GetVisibleRequest;
use aruna_ops_data::metadata::checkpoint_window::{CheckpointWindowOperation, due};
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentError, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::delete_document::DeleteDocumentOperation;
use aruna_ops_data::metadata::forward::routed::status::LocalStatusOperation;
use aruna_ops_data::metadata::get_document::{GetDocumentError, GetDocumentOperation};
use aruna_ops_data::metadata::iri_index::ReferenceLookupOperation;
use aruna_ops_data::metadata::list_documents::ListDocumentsOperation;
use aruna_ops_data::metadata::local_query::LocalQueryOperation;
use aruna_ops_data::metadata::materialization_queue::RequeueParkedOperation;
use aruna_ops_data::metadata::profile::validation::ValidationStatusOperation;
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::metadata::registry_cache::RegistryReadOperation;
use aruna_ops_data::metadata::text_search::LocalSearchOperation;
use aruna_ops_data::metadata::update_document::{
    UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation,
};
use aruna_ops_data::metadata::update_entry::UpdateEntryOperation;
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::{SecondNode, deliver_changes, process_materialization_batch};
use aruna_test_harness::projection::{drain_projection_queue, project_create_events};
use aruna_test_harness::projection::{
    project_logged_event, replay_event_log, schedule_projection_drain,
};
use byteview::ByteView;
use tempfile::TempDir;
use ulid::Ulid;

struct TestContext {
    _metadata_dir: TempDir,
    actor: Actor,
    config: RealmConfigDocument,
    context: Arc<DriverContext>,
}

#[tokio::test]
async fn lost_response_retries() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = mint_local_document(
        &test.config,
        &test.actor,
        group_id,
        "datasets/lost-response",
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();
    let config = CreateDocumentConfig {
        actor: test.actor.clone(),
        group_id,
        document_id,
        document_path: "datasets/lost-response".to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Lost Response".to_string(),
            description: "Retry before asynchronous projection".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    };

    // Drive only the durable create operation, then discard its response. The
    // public wrapper has not scheduled projection, so the registry remains empty.
    let accepted = drive(
        CreateDocumentOperation::new(config.clone()),
        test.context.as_ref(),
    )
    .await?;
    assert!(
        drive(ListDocumentsOperation::new(group_id), test.context.as_ref(),)
            .await?
            .is_empty()
    );

    let retried = drive(
        CreateDocumentOperation::new(config.clone()),
        test.context.as_ref(),
    )
    .await?;

    assert_eq!(retried, accepted);
    let group_error = drive(
        CreateDocumentOperation::new(CreateDocumentConfig {
            group_id: Ulid::generate(),
            ..config.clone()
        }),
        test.context.as_ref(),
    )
    .await
    .expect_err("an accepted document id cannot move groups");
    assert_eq!(group_error, CreateDocumentError::DocumentAlreadyExists);
    let path_error = drive(
        CreateDocumentOperation::new(CreateDocumentConfig {
            document_path: "datasets/other".to_string(),
            ..config
        }),
        test.context.as_ref(),
    )
    .await
    .expect_err("an accepted document id cannot change path");
    assert_eq!(path_error, CreateDocumentError::DocumentAlreadyExists);
    let events = read_create_events(&test, document_id).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_id, accepted.event_id);
    Ok(())
}

impl TestContext {
    // The bucket the create operation would have chosen on this node.
    fn placement(&self, group_id: Ulid, document_id: Ulid, document_path: &str) -> PlacementRef {
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let (strategy, _) = strategy_for_target(
            &self.config,
            &target,
            PlacementResolutionContext {
                group_id: Some(group_id),
                metadata_path: Some(document_path),
            },
        )
        .expect("metadata strategy resolves");
        choose_origin_bucket(
            &self.config,
            strategy,
            self.actor.node_id,
            &subject_bytes(&target),
        )
        .expect("origin holds a bucket")
    }
}

#[tokio::test]
async fn metadata_roundtrip_works() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context().await?;
    let group_id = Ulid::generate();
    let document_id = mint_local_document(
        &test.config,
        &test.actor,
        group_id,
        "datasets/public-dataset",
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();

    let created = drive(
        CreateDocumentOperation::new(CreateDocumentConfig {
            actor: test.actor.clone(),
            group_id,
            document_id,
            document_path: "datasets/public-dataset".to_string(),
            public: false,
            payload: CreateDocumentPayload::Scaffold {
                name: "Initial Dataset".to_string(),
                description: "Created through Craqle".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
        }),
        test.context.as_ref(),
    )
    .await?
    .record;

    assert_eq!(created.document_id, document_id);
    assert_eq!(
        created.graph_iri,
        format!("https://w3id.org/aruna/{document_id}")
    );
    assert_eq!(created.document_path, "datasets/public-dataset");
    assert_eq!(created.holder_node_ids, vec![test.actor.node_id]);

    let create_events = read_create_events(&test, document_id).await?;
    assert_eq!(create_events.len(), 1);
    let create_event = &create_events[0];
    assert_eq!(create_event.record, created);
    assert_eq!(create_event.user_id, test.actor.user_id);
    assert_eq!(create_event.node_id, test.actor.node_id);
    assert!(matches!(
        &create_event.payload,
        MetadataEventPayload::Scaffold { name, .. } if name == "Initial Dataset"
    ));

    let listed_before_projection =
        drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert!(listed_before_projection.is_empty());

    let replayed = replay_event_log(test.context.as_ref()).await?;
    assert_eq!(replayed, 1);
    let materialized = process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(materialized.processed, 1);

    let listed = drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert_eq!(listed, vec![created.clone()]);

    let fetched = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await?;
    assert_eq!(fetched.record, created);
    assert!(fetched.jsonld.contains("Initial Dataset"));
    assert!(
        fetched
            .jsonld
            .contains(&format!("https://w3id.org/aruna/{document_id}"))
    );

    let updated_jsonld = format!(
        r#"{{
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {{
      "@id": "ro-crate-metadata.json",
      "@type": "CreativeWork",
      "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
      "about": {{"@id": "https://w3id.org/aruna/{document_id}"}}
    }},
    {{
      "@id": "https://w3id.org/aruna/{document_id}",
      "@type": "Dataset",
      "name": "Updated Dataset",
      "description": "Updated through Craqle",
      "datePublished": "2026-02-01",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    }}
  ]
}}"#
    );

    let updated = drive(
        UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: test.actor.clone(),
            group_id,
            document_id,
            public: Some(true),
            mutation: UpdateDocumentMutation::ReplaceRoCrate {
                jsonld: updated_jsonld,
            },
            expected_revision: None,
        }),
        test.context.as_ref(),
    )
    .await?;
    assert!(updated.public);

    let materialized = process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(materialized.processed, 1);

    let fetched_after_update = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await?;
    assert!(fetched_after_update.record.public);
    assert!(fetched_after_update.jsonld.contains("Updated Dataset"));
    assert!(
        fetched_after_update
            .jsonld
            .contains("Updated through Craqle")
    );

    drive(
        DeleteDocumentOperation::new(test.actor.clone(), group_id, document_id),
        test.context.as_ref(),
    )
    .await?;

    let deleted = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await;
    assert!(matches!(deleted, Err(GetDocumentError::DocumentNotFound)));

    if let Some(net_handle) = &test.context.net_handle {
        net_handle.shutdown().await;
    }

    Ok(())
}

/// Runs an operation without its pauses.
#[derive(Debug, PartialEq)]
struct Unpaused<O>(O);

impl<O: Operation> Operation for Unpaused<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        match self.0.next(result)? {
            Next::Call(IoCall::Delay(_)) => self.next(IoResult::Woke),
            next => Ok(next),
        }
    }
}

/// Creates a private document and builds its graph.
async fn built_document(
    test: &TestContext,
    path: &str,
) -> Result<MetadataRegistryRecord, Box<dyn std::error::Error>> {
    let group_id = Ulid::generate();
    let (ids, now_ms) = (
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    );
    let document_id =
        mint_local_document(&test.config, &test.actor, group_id, path, ids, now_ms)?.as_ulid();
    let create = CreateDocumentOperation::new(CreateDocumentConfig {
        actor: test.actor.clone(),
        group_id,
        document_id,
        document_path: path.to_string(),
        public: false,
        payload: CreateDocumentPayload::Scaffold {
            name: "Crate 0".to_string(),
            description: "Replaced by its tests".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    });
    let created = drive(create, test.context.as_ref()).await?;
    replay_event_log(test.context.as_ref()).await?;
    process_materialization_batch(test.context.as_ref()).await?;
    Ok(created.record)
}

/// Replaces the crate of `record` by one with this name.
async fn replace_crate(
    test: &TestContext,
    record: &MetadataRegistryRecord,
    (public, name): (bool, &str),
) -> Result<MetadataRegistryRecord, UpdateDocumentError> {
    let jsonld = named_crate(record, name);
    let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
        actor: test.actor.clone(),
        group_id: record.group_id,
        document_id: record.document_id,
        public: Some(public),
        mutation: UpdateDocumentMutation::ReplaceRoCrate { jsonld },
        expected_revision: None,
    });
    let entry = UpdateEntryOperation::new(update, Some(test.actor.node_id));
    drive(Unpaused(entry), test.context.as_ref()).await
}

/// The whole crate of the document of `record`, with this name.
fn named_crate(record: &MetadataRegistryRecord, name: &str) -> String {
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
}

// A crate that replaces another takes back all of it, also when the graph of the other one was not
// built yet. An export shows one name of several, so the graph itself is asked.
#[tokio::test]
async fn replaced_words_go() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/replaced").await?;
    replace_crate(&test, &record, (false, "Crate 1")).await?;
    if let Err(error) = replace_crate(&test, &record, (true, "Crate 2")).await {
        assert!(matches!(error, UpdateDocumentError::GraphPending { .. }));
        process_materialization_batch(context).await?;
        replace_crate(&test, &record, (true, "Crate 2")).await?;
    }
    process_materialization_batch(context).await?;

    let snapshot = MetadataEffect::GraphSnapshot {
        graph_iri: record.graph_iri,
    };
    let snapshot = aruna_runner::testing::send_metadata_effect(context, snapshot).await;
    let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = snapshot else {
        panic!("the graph is there: {snapshot:?}");
    };
    let objects = snapshot.quads.iter().map(|quad| quad.object.0.as_str());
    let names: Vec<&str> = objects.filter(|name| name.contains("Crate ")).collect();
    assert_eq!(names, ["\"Crate 2\""]);
    Ok(())
}

/// A file of a crate that names what it is based on.
fn based_file(id: &str, source: &str) -> MetadataBatchSource {
    let jsonld = format!(
        r#"{{"@id": "{id}", "@type": "File", "name": "{id}", "isBasedOn": {{"@id": "{source}"}}}}"#
    );
    MetadataBatchSource::UpsertDataEntity { jsonld }
}

/// How many documents name `object` through this property of schema.org.
async fn naming(
    test: &TestContext,
    property: &str,
    object: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let property = format!("http://schema.org/{property}");
    let lookup = ReferenceLookupOperation::new((&property, object), (None, 10));
    Ok(drive(lookup, test.context.as_ref()).await?.0.len())
}

// Another node changed a document before this node did, and its changes arrive afterwards. A search
// by reference then finds what they named, not what one of them took back, and still all the rest.
#[tokio::test]
async fn late_references_found() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/late-references").await?;
    let mut other = SecondNode::join(context, &record).await;
    let (kept, gone) = ("https://example.org/kept", "https://example.org/gone");
    let removal = MetadataBatchSource::RemoveDataEntity {
        id: "gone.txt".to_string(),
    };
    let mut changes = Vec::new();
    for source in [
        based_file("kept.txt", kept),
        based_file("gone.txt", gone),
        removal,
    ] {
        changes.push(other.change(source).await);
    }

    replace_crate(&test, &record, (false, "Crate 1")).await?;
    process_materialization_batch(context).await?;
    let license = "https://creativecommons.org/licenses/by/4.0/";
    assert_eq!(naming(&test, "license", license).await?, 1);
    deliver_changes(context, changes).await;
    assert_eq!(naming(&test, "license", license).await?, 1, "as before");
    assert_eq!(naming(&test, "isBasedOn", kept).await?, 1, "merged late");
    assert_eq!(naming(&test, "isBasedOn", gone).await?, 0, "taken back");
    Ok(())
}

// More changes arrive late than one finish usually takes, and the last one takes back what the one
// before it named. They still count together.
#[tokio::test]
async fn late_batch_whole() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/late-batch").await?;
    let mut other = SecondNode::join(context, &record).await;
    let mut changes = Vec::new();
    for index in 0..255 {
        let source = based_file("kept.txt", &format!("https://example.org/{index}"));
        changes.push(other.change(source).await);
    }
    let gone = "https://example.org/gone";
    changes.push(other.change(based_file("gone.txt", gone)).await);
    let removal = MetadataBatchSource::RemoveDataEntity {
        id: "gone.txt".to_string(),
    };
    changes.push(other.change(removal).await);

    replace_crate(&test, &record, (false, "Crate 1")).await?;
    process_materialization_batch(context).await?;
    deliver_changes(context, changes).await;
    let kept = "https://example.org/254";
    assert_eq!(naming(&test, "isBasedOn", kept).await?, 1, "merged late");
    assert_eq!(naming(&test, "isBasedOn", gone).await?, 0, "taken back");
    Ok(())
}

// The verdict on a document counts for the crate with the change that was merged late. It covers a
// later private change as well, so an entry from before that one does not show it.
#[tokio::test]
async fn late_verdict_counts() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/late-verdict").await?;
    let mut other = SecondNode::join(context, &record).await;
    let late = other.change(based_file("late.txt", "https://example.org/late"));
    let late = late.await;

    let open = replace_crate(&test, &record, (true, "Crate 1")).await?;
    process_materialization_batch(context).await?;
    let private = replace_crate(&test, &record, (false, "Crate 2")).await?;
    process_materialization_batch(context).await?;
    let stale = async |record: &MetadataRegistryRecord| {
        let verdict = ValidationStatusOperation::new(record.clone());
        drive(verdict, context)
            .await
            .map(|verdict| verdict.stale_reason)
    };
    assert_eq!(stale(&private).await?, None);

    deliver_changes(context, vec![late]).await;
    assert_eq!(
        stale(&private).await?,
        None,
        "the verdict of the merged crate"
    );
    let changed = Some("dataset_revision_changed".to_string());
    assert_eq!(stale(&open).await?, changed, "a verdict of a later change");
    Ok(())
}

// A private change is built late, while the one that opens the document again waits for a change in
// between. Until the opening is built as well, nobody without rights gets a verdict, and the one for
// the others is still from before.
#[tokio::test]
async fn pending_reopen_waits() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/pending-reopen").await?;
    seed_group(&test, record.group_id).await?;
    let open = replace_crate(&test, &record, (true, "Visible")).await?;
    process_materialization_batch(context).await?;
    let mut events = read_create_events(&test, open.document_id).await?;
    let replacement = events.pop().ok_or("the replacement")?.payload;
    let MetadataEventPayload::ApplyBatch { authored, .. } = replacement else {
        return Err("a replacement is a batch".into());
    };

    let mut other = SecondNode::join(context, &open).await;
    let private = authored.jsonld().replace("Visible", "Private");
    let private = MetadataBatchSource::ReplaceRoCrate { jsonld: private };
    let mut closed = other.change(private).await;
    closed.record.public = false;
    let between = based_file("between.txt", "https://example.org/between");
    let between = other.change(between).await;
    let reopened = other.change(authored).await;
    let opening = reopened.event_id;

    let shown = async || {
        let request = GetVisibleRequest {
            document_id: open.document_id,
            auth: None,
        };
        let read = LocalStatusOperation::new((test.actor.realm_id, None), request, None, false);
        let verdict = drive(read, context).await?;
        Ok::<_, MetadataApiError>((verdict.dataset_revision, verdict.stale_reason))
    };
    deliver_changes(context, vec![reopened, closed]).await;
    assert_eq!(shown().await, Err(MetadataApiError::NotFound));
    let row = drive(DocumentRecordOperation::new(open.document_id), context).await?;
    let before = ValidationStatusOperation::new(row.ok_or("the entry")?);
    let before = drive(before, context).await?.dataset_revision;
    assert_eq!(before, open.last_event_id, "the one from before");

    deliver_changes(context, vec![between]).await;
    let built = poll_until(Duration::from_secs(30), async || {
        process_materialization_batch(context).await.ok()?;
        (shown().await.ok()? == (opening, None)).then_some(())
    });
    built.await.ok_or("the verdict of the opened document")?;
    let license = "https://creativecommons.org/licenses/by/4.0/";
    assert_eq!(naming(&test, "license", license).await?, 1);
    Ok(())
}

// The marker of a create stays while no holder can open its topic. Its graph is there, so it holds
// back no change.
#[tokio::test]
async fn kept_marker_passes() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let record = built_document(&test, "datasets/kept-marker").await?;
    let marker = StorageEffect::Write {
        key_space: PENDING_PROJECTION_KEYSPACE,
        key: pending_projection_key(record.document_id, record.last_event_id),
        value: ByteView::from(Vec::new()),
        txn_id: None,
    };
    let storage = &test.context.storage_handle;
    let written = storage.send_storage_effect(marker).await;
    assert!(matches!(
        written,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    replace_crate(&test, &record, (false, "Crate 1")).await?;
    Ok(())
}

/// Stores the group, whose policies every read asks for.
async fn seed_group(test: &TestContext, group_id: Ulid) -> Result<(), Box<dyn std::error::Error>> {
    let Actor {
        user_id, realm_id, ..
    } = test.actor;
    let rights = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    let group = Group {
        display_name: "readers".to_string(),
        group_id,
        realm_id,
        roles: rights.roles.keys().copied().collect(),
        owner: user_id,
    };
    let key = ByteView::from(group_id.to_bytes());
    let rows = vec![
        (
            GROUP_KEYSPACE,
            key.clone(),
            group.to_bytes(&test.actor)?.into(),
        ),
        (AUTH_KEYSPACE, key, rights.to_bytes(&test.actor)?.into()),
    ];
    aruna_runner::testing::write_entries(&test.context.storage_handle, rows).await;
    Ok(())
}

/// The names of the crates that everybody may read.
async fn open_names(test: &TestContext) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let sparql = "SELECT ?name WHERE { ?crate <http://schema.org/name> ?name }".to_string();
    let query = LocalQueryOperation::new((test.actor.realm_id, None), None, sparql);
    let MetadataQueryResults::Solutions(rows) = drive(query, test.context.as_ref()).await? else {
        return Err("a selection answers with rows".into());
    };
    Ok(rows.into_iter().flat_map(BTreeMap::into_values).collect())
}

// A change that replaces the crate and opens the document lets everybody in once the new crate is
// there, so nobody new reads the one before it.
#[tokio::test]
async fn readers_follow_content() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let record = built_document(&test, "datasets/opened").await?;
    seed_group(&test, record.group_id).await?;

    let updated = replace_crate(&test, &record, (true, "Crate 1")).await?;
    assert!(updated.public, "the caller hears of the change it made");
    let names = open_names(&test).await?;
    assert!(names.is_empty(), "read before the new crate: {names:?}");

    process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(open_names(&test).await?, ["\"Crate 1\""]);
    Ok(())
}

// A change that opens a document may fill the history. Its build makes room for the next change, and
// everybody reads the new crate, and nothing before it, also with that checkpoint behind it.
#[tokio::test]
async fn opening_checks_window() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/opening-window").await?;
    seed_group(&test, record.group_id).await?;
    // The log holds each text twice, in the crate and in its graph changes.
    let text = |letter: &str, parts: u64| letter.repeat((RAW_BYTES_LIMIT / 64 * parts) as usize);
    let window_due = async |holders: u64| {
        let window = CheckpointWindowOperation::new(record.document_id);
        let share = (
            u64::from(EVENT_LIMIT - 1) / holders,
            RAW_BYTES_LIMIT / holders,
        );
        drive(window, context)
            .await
            .map(|used| due(used, share, true))
    };
    replace_crate(&test, &record, (false, &text("a", 8))).await?;
    process_materialization_batch(context).await?;
    assert!(!window_due(1).await?);
    replace_crate(&test, &record, (true, &text("b", 12))).await?;
    assert!(window_due(1).await?, "the opening fills the window");

    process_materialization_batch(context).await?;
    let events = read_create_events(&test, record.document_id).await?;
    let kinds = events
        .iter()
        .map(|event| event.payload.materialization_kind());
    let kinds: Vec<_> = kinds.collect();
    assert_eq!(
        kinds,
        ["scaffold", "apply_batch", "apply_batch", "checkpoint"]
    );
    let checkpoint = events.last().map(|event| &event.payload);
    let expected = MetadataEventPayload::Checkpoint { snapshot: None };
    assert!(checkpoint == Some(&expected), "it was still closed");
    assert!(!window_due(3).await?, "a checkpoint asks for no other one");
    let opened = format!("\"{}\"", text("b", 12));
    let early = open_names(&test).await?;
    assert!(early == [opened.clone()], "{} names", early.len());

    // A node that starts now reads its log again.
    replay_event_log(context).await?;
    process_materialization_batch(context).await?;
    let shown = open_names(&test).await?;
    assert!(shown == [opened], "{} names", shown.len());
    // The checkpoint counts from the next change on, so the one after that finds room again.
    for letter in ["c", "d"] {
        replace_crate(&test, &record, (false, &text(letter, 9))).await?;
        process_materialization_batch(context).await?;
        process_materialization_batch(context).await?;
    }
    Ok(())
}

/// Sets the queued build of a change aside, as after many failures.
async fn set_aside(
    context: &DriverContext,
    change: &MetadataEventRecord,
) -> Result<(), Box<dyn std::error::Error>> {
    let letter = DeadLetterRecord {
        job: MetadataMaterializationRecord::new(change, 1),
        last_error: "failed too often".to_string(),
        parked_at_ms: 1,
        parks: 1,
        requeue_at_ms: 1,
    };
    let rows = vec![dead_letter_entry(&letter)?];
    aruna_runner::testing::write_entries(&context.storage_handle, rows).await;
    let queued = StorageEffect::Delete {
        key_space: DOCUMENT_JOB_KEYSPACE,
        key: document_job_key(change.record.document_id, change.event_id),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(queued).await;
    Ok(())
}

/// Moves the queued build of a change to another time.
async fn set_due(
    context: &DriverContext,
    change: &MetadataEventRecord,
    due_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let key = document_job_key(change.record.document_id, change.event_id).to_vec();
    let storage = &context.storage_handle;
    let job = aruna_runner::testing::read_value(storage, DOCUMENT_JOB_KEYSPACE, key).await;
    let mut job: MetadataMaterializationRecord = postcard::from_bytes(&job.ok_or("a queued job")?)?;
    job.due_at_ms = due_ms;
    let rows = vec![document_job_entry(&job)?, materialization_job_entry(&job)?];
    aruna_runner::testing::write_entries(storage, rows).await;
    Ok(())
}

// The build of a change is set aside, so the graph lacks its words and a new crate could not take
// them back. A closed document waits for that build, while an open one goes on as before.
#[tokio::test]
async fn closed_change_waits() -> Result<(), Box<dyn std::error::Error>> {
    for open in [false, true] {
        let test = build_offline_context().await?;
        let context = test.context.as_ref();
        let record = built_document(&test, "datasets/change-aside").await?;
        seed_group(&test, record.group_id).await?;
        replace_crate(&test, &record, (open, "Crate 1")).await?;
        process_materialization_batch(context).await?;
        let aside = replace_crate(&test, &record, (open, "Crate 2")).await?;
        let events = read_create_events(&test, record.document_id).await?;
        let aside = events
            .into_iter()
            .find(|event| event.event_id == aside.last_event_id)
            .ok_or("the logged change")?;
        set_aside(context, &aside).await?;

        let planned = replace_crate(&test, &record, (true, "Crate 3")).await;
        if open {
            planned?;
            continue;
        }
        let expected = aside.event_id;
        assert_eq!(planned, Err(UpdateDocumentError::GraphPending { expected }));
        let tried = drive(RequeueParkedOperation::new(), context).await?;
        assert_eq!(tried, 1, "the change set aside is tried again");
        process_materialization_batch(context).await?;
        replace_crate(&test, &record, (true, "Crate 3")).await?;
        process_materialization_batch(context).await?;
        assert_eq!(open_names(&test).await?, ["\"Crate 3\""]);
    }
    Ok(())
}

// The checkpoint that follows a closing arrives before it, together with the change that opened the
// document or after it. Nobody reads the private words, and the closing still counts.
#[tokio::test]
async fn checkpoint_before_closing() -> Result<(), Box<dyn std::error::Error>> {
    for opened in [true, false] {
        let source = build_offline_context().await?;
        let reader = build_offline_context().await?;
        let record = built_document(&source, "datasets/early-checkpoint").await?;
        seed_group(&reader, record.group_id).await?;
        replace_crate(&source, &record, (true, "Open words")).await?;
        process_materialization_batch(&source.context).await?;
        let mut events = read_create_events(&source, record.document_id).await?;
        let mut together = Vec::new();
        if !opened {
            together.extend(events.pop());
        }
        deliver_changes(&reader.context, events).await;
        assert_eq!(open_names(&reader).await?.len(), usize::from(opened));

        let closed = replace_crate(&source, &record, (false, "Private words")).await?;
        process_materialization_batch(&source.context).await?;
        let graph_iri = record.graph_iri.clone();
        let read = MetadataEffect::GraphSnapshot { graph_iri };
        let read = aruna_runner::testing::send_metadata_effect(&source.context, read).await;
        let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = read else {
            panic!("the graph is read");
        };
        let events = read_create_events(&source, record.document_id).await?;
        let closing = events.last().ok_or("the logged closing")?.clone();
        let mut checkpoint = later(closing.clone(), &closed);
        let snapshot = Some(snapshot);
        checkpoint.payload = MetadataEventPayload::Checkpoint { snapshot };
        together.push(checkpoint);
        deliver_changes(&reader.context, together).await;
        assert_eq!(open_names(&reader).await?, ["\"Open words\""]);
        deliver_changes(&reader.context, vec![closing]).await;
        assert!(open_names(&reader).await?.is_empty());
    }
    Ok(())
}

// A checkpoint without a snapshot is built while the change before it waits for another try, or is
// set aside after many. It opens no closed document on its own, but an open one goes on. Once both
// are built, everybody reads the new crate.
#[tokio::test]
async fn empty_checkpoint_waits() -> Result<(), Box<dyn std::error::Error>> {
    for (open_before, aside) in [(false, false), (false, true), (true, false)] {
        let test = build_offline_context().await?;
        let context = test.context.as_ref();
        let record = built_document(&test, "datasets/waiting-change").await?;
        seed_group(&test, record.group_id).await?;
        replace_crate(&test, &record, (open_before, "Crate 1")).await?;
        process_materialization_batch(context).await?;
        let waiting = replace_crate(&test, &record, (true, "Crate 2")).await?;
        let events = read_create_events(&test, record.document_id).await?;
        let waiting = events
            .into_iter()
            .find(|event| event.event_id == waiting.last_event_id)
            .ok_or("the logged change")?;
        let mut checkpoint = waiting.clone();
        checkpoint.event_id = waiting.event_id.increment().expect("a later id");
        checkpoint.record.last_event_id = checkpoint.event_id;
        checkpoint.payload = MetadataEventPayload::Checkpoint { snapshot: None };
        if aside {
            set_aside(context, &waiting).await?;
        } else {
            set_due(context, &waiting, u64::MAX).await?;
        }
        write_pending_event(&test, &checkpoint).await?;
        let projected = project_create_events(context, vec![checkpoint.clone()], None).await?;
        assert_eq!(projected, 1);

        process_materialization_batch(context).await?;
        let shown = open_names(&test).await?;
        let before: &[&str] = if open_before { &["\"Crate 1\""] } else { &[] };
        assert_eq!(shown, before);
        let key = materialization_status_key(record.document_id).to_vec();
        let space = MATERIALIZATION_STATUS_KEYSPACE;
        let status = aruna_runner::testing::read_value(&context.storage_handle, space, key).await;
        let status: MaterializationStatusRecord =
            postcard::from_bytes(&status.ok_or("a stored status")?)?;
        assert_eq!(status.event_id, checkpoint.event_id);
        let built = status.state == MaterializationState::Materialized;
        assert_eq!(built, open_before, "{status:?}");

        if aside {
            let tried = drive(RequeueParkedOperation::new(), context).await?;
            assert_eq!(tried, 1, "the change set aside is tried again");
        } else {
            set_due(context, &waiting, 1).await?;
        }
        if !open_before {
            set_due(context, &checkpoint, 1).await?;
        }
        process_materialization_batch(context).await?;
        assert_eq!(open_names(&test).await?, ["\"Crate 2\""]);
    }
    Ok(())
}

/// A person that a crate names beside its files.
const PERSON: &str = r##"{"@id": "#person", "@type": "Person", "name": "Ada"}"##;

/// Saves the whole crate at another node, which names who may read it.
async fn save_there(
    node: &mut SecondNode,
    record: &MetadataRegistryRecord,
    (public, name): (bool, &str),
) -> MetadataEventRecord {
    let jsonld = named_crate(record, name);
    let mut saved = node
        .change(MetadataBatchSource::ReplaceRoCrate { jsonld })
        .await;
    saved.record.public = public;
    saved
}

/// The change of another node as if it was made right after the newest one here.
fn later(mut change: MetadataEventRecord, newest: &MetadataRegistryRecord) -> MetadataEventRecord {
    change.event_id = newest.last_event_id.increment().expect("a later id");
    change.record.last_event_id = change.event_id;
    change.record.updated_at_ms = change.event_id.timestamp_ms();
    change
}

/// Changes a single entry of the document here, which names no visibility.
async fn change_person(
    test: &TestContext,
    record: &MetadataRegistryRecord,
) -> Result<MetadataRegistryRecord, UpdateDocumentError> {
    let update = UpdateDocumentOperation::new(UpdateDocumentConfig {
        actor: test.actor.clone(),
        group_id: record.group_id,
        document_id: record.document_id,
        public: None,
        mutation: UpdateDocumentMutation::UpsertContextualEntity {
            jsonld: PERSON.to_string(),
        },
        expected_revision: None,
    });
    let entry = UpdateEntryOperation::new(update, Some(test.actor.node_id));
    drive(Unpaused(entry), test.context.as_ref()).await
}

/// The change as the first one of yet another node, which knew the same.
fn made_by(seed: u8, mut change: MetadataEventRecord) -> MetadataEventRecord {
    change.node_id = iroh::SecretKey::from_bytes(&[seed; 32]).public();
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut change.payload {
        (batch.actor, batch.counter) = (*change.node_id.as_bytes(), 1);
        for op in &mut batch.ops {
            if let MetadataQuadOp::Add { dot, .. } = op {
                (dot.actor, dot.counter) = (batch.actor, 1);
            }
        }
    }
    change
}

/// The newest entry that this node sends to the others.
async fn newest_sent(
    test: &TestContext,
) -> Result<MetadataRegistryRecord, Box<dyn std::error::Error>> {
    let storage = &test.context.storage_handle;
    let sent = aruna_runner::testing::scan_prefix(storage, SYNC_OUTBOX_KEYSPACE, &[]).await;
    let sent = sent.iter().filter_map(|(_, row)| {
        let row: DocumentOutboxRecord = postcard::from_bytes(row).ok()?;
        match (row.target, row.event) {
            (
                DocumentTarget::MetadataRegistry { .. },
                DocumentOutboxEvent::Upsert { bytes, .. },
            ) => Some((row.outbox_id, postcard::from_bytes(&bytes).ok()?)),
            _ => None,
        }
    });
    let newest = sent.max_by_key(|(_, entry): &(_, MetadataRegistryRecord)| entry.freshness());
    let (outbox_id, entry) = newest.ok_or("a sent entry")?;
    // An open entry goes out under the id of its event, and an id goes out only once.
    assert!(entry.public || outbox_id != entry.last_event_id);
    Ok(entry)
}

/// Changes the same entry at another node.
async fn change_there(node: &mut SecondNode) -> MetadataEventRecord {
    let jsonld = PERSON.to_string();
    node.change(MetadataBatchSource::UpsertContextualEntity { jsonld })
        .await
}

// This node closed the document with new content. Another node, which did not know that yet, changed
// a single entry a moment later. Its change opens nothing.
#[tokio::test]
async fn entry_opens_nothing() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/entry-after-close").await?;
    seed_group(&test, record.group_id).await?;
    let open = replace_crate(&test, &record, (true, "Open words")).await?;
    process_materialization_batch(context).await?;
    assert_eq!(open_names(&test).await?, ["\"Open words\""]);
    let mut other = SecondNode::join(context, &open).await;

    let closed = replace_crate(&test, &record, (false, "Private words")).await?;
    process_materialization_batch(context).await?;
    assert!(open_names(&test).await?.is_empty());
    let entry = change_there(&mut other).await;
    deliver_changes(context, vec![later(entry, &closed)]).await;
    let shown = open_names(&test).await?;
    assert!(shown.is_empty(), "read without an account: {shown:?}");
    Ok(())
}

// The same two changes in the other order: this node changed the entry, and the change that closed
// the document arrives afterwards. The document closes here as well.
#[tokio::test]
async fn late_close_counts() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/close-after-entry").await?;
    seed_group(&test, record.group_id).await?;
    let open = replace_crate(&test, &record, (true, "Open words")).await?;
    process_materialization_batch(context).await?;
    let mut other = SecondNode::join(context, &open).await;
    let closed = save_there(&mut other, &open, (false, "Private words")).await;

    let entry = change_person(&test, &open).await?;
    assert!(entry.last_event_id > closed.event_id && entry.public);
    process_materialization_batch(context).await?;
    deliver_changes(context, vec![closed]).await;
    let shown = open_names(&test).await?;
    assert!(shown.is_empty(), "read without an account: {shown:?}");

    // Other nodes may have the open entry of the newer change, so this one tells them.
    let sent = newest_sent(&test).await?;
    assert_eq!(
        (sent.public, sent.last_event_id),
        (false, entry.last_event_id)
    );
    Ok(())
}

// The document is opened with a new crate, and a node that did not know that changes a single entry a
// moment later. Everybody reads the new crate, in whichever order the two arrive.
#[tokio::test]
async fn opening_outlives_entry() -> Result<(), Box<dyn std::error::Error>> {
    for opened_here in [true, false] {
        let test = build_offline_context().await?;
        let context = test.context.as_ref();
        let record = built_document(&test, "datasets/entry-after-opening").await?;
        seed_group(&test, record.group_id).await?;
        let closed = replace_crate(&test, &record, (false, "Private words")).await?;
        process_materialization_batch(context).await?;
        let mut other = SecondNode::join(context, &closed).await;
        if opened_here {
            let opened = replace_crate(&test, &record, (true, "Open words")).await?;
            process_materialization_batch(context).await?;
            let entry = change_there(&mut other).await;
            deliver_changes(context, vec![later(entry, &opened)]).await;
        } else {
            let opened = save_there(&mut other, &closed, (true, "Open words")).await;
            let entry = change_person(&test, &closed).await?;
            assert!(entry.last_event_id > opened.event_id && !entry.public);
            process_materialization_batch(context).await?;
            // Somebody with rights reads the summary of the closed document.
            let before = drive(SummaryOperation::new(&entry), context).await?;
            assert!(before.contains("Private words"), "{before}");
            deliver_changes(context, vec![opened]).await;
            let now = drive(DocumentRecordOperation::new(entry.document_id), context).await?;
            let now = now.ok_or("the entry")?;
            assert_eq!((now.public, now.last_event_id), (true, entry.last_event_id));
            let summary = drive(SummaryOperation::new(&now), context).await?;
            assert!(!summary.contains("Private words"), "{summary}");
        }
        let mut shown = open_names(&test).await?;
        shown.sort();
        assert_eq!(shown, ["\"Ada\"", "\"Open words\""], "here: {opened_here}");
    }
    Ok(())
}

// Three nodes change an open document: one closes it, one that knew that opens it again, and one that
// knew neither changes an entry. In every order everybody reads the same at the end, and never the
// private words.
#[tokio::test]
async fn orders_end_alike() -> Result<(), Box<dyn std::error::Error>> {
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let test = build_offline_context().await?;
        let context = test.context.as_ref();
        let record = built_document(&test, "datasets/three-changes").await?;
        seed_group(&test, record.group_id).await?;
        let open = replace_crate(&test, &record, (true, "Open words")).await?;
        process_materialization_batch(context).await?;
        let mut first = SecondNode::join(context, &open).await;
        let mut third = SecondNode::join(context, &open).await;
        let closing = save_there(&mut first, &open, (false, "Private words")).await;
        let opening = save_there(&mut first, &open, (true, "New words")).await;
        let opening = made_by(78, opening);
        let entry = later(change_there(&mut third).await, &opening.record);
        let entry = made_by(79, entry);
        let changes = [closing, opening, entry];
        for change in order {
            deliver_changes(context, vec![changes[change].clone()]).await;
            let shown = open_names(&test).await?;
            assert!(
                shown.iter().all(|name| name != "\"Private words\""),
                "{order:?}"
            );
        }
        // An opening that came before the closing it knew was waiting for that one.
        if set_due(context, &changes[1], 1).await.is_ok() {
            process_materialization_batch(context).await?;
        }
        let mut shown = open_names(&test).await?;
        shown.sort();
        assert_eq!(shown, ["\"Ada\"", "\"New words\""], "{order:?}");
    }
    Ok(())
}

// Two nodes save the whole crate at the same moment, one for everybody and one not. The document
// stays closed in both orders, until somebody who knows both opens it.
#[tokio::test]
async fn unknown_closing_wins() -> Result<(), Box<dyn std::error::Error>> {
    for closing_last in [false, true] {
        let test = build_offline_context().await?;
        let context = test.context.as_ref();
        let record = built_document(&test, "datasets/two-saves").await?;
        seed_group(&test, record.group_id).await?;
        let open = replace_crate(&test, &record, (true, "Open words")).await?;
        process_materialization_batch(context).await?;
        let mut first = SecondNode::join(context, &open).await;
        let mut second = SecondNode::join(context, &open).await;
        let closing = save_there(&mut first, &open, (false, "Private words")).await;
        let opening = save_there(&mut second, &open, (true, "New words")).await;
        let opening = made_by(78, later(opening, &closing.record));
        let mut changes = [closing, opening];
        if closing_last {
            changes.reverse();
        }
        for change in changes {
            deliver_changes(context, vec![change]).await;
        }
        assert!(open_names(&test).await?.is_empty(), "{closing_last}");

        // The next change of an entry does not wait for that opening, and opens nothing either.
        let entry = change_person(&test, &open).await?;
        assert!(!entry.public);
        process_materialization_batch(context).await?;
        assert!(open_names(&test).await?.is_empty(), "{closing_last}");
        replace_crate(&test, &record, (true, "Last words")).await?;
        process_materialization_batch(context).await?;
        assert_eq!(open_names(&test).await?, ["\"Last words\""]);
    }
    Ok(())
}

// This node opens a closed document while another one saves it for few readers again. The opening opens
// nothing, and the nodes that only list the document hear that their open entry does not count.
#[tokio::test]
async fn refused_opening_told() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/refused-opening").await?;
    seed_group(&test, record.group_id).await?;
    let closed = replace_crate(&test, &record, (false, "Private words")).await?;
    process_materialization_batch(context).await?;
    let mut other = SecondNode::join(context, &closed).await;
    let closing = save_there(&mut other, &closed, (false, "Other private words")).await;
    let opening = replace_crate(&test, &record, (true, "Open words")).await?;
    assert!(newest_sent(&test).await?.public, "sent with the save");
    deliver_changes(context, vec![closing]).await;
    for _ in 0..2 {
        drain_projection_queue(context).await?;
        let sent = newest_sent(&test).await?;
        assert_eq!(
            (sent.public, sent.last_event_id),
            (false, opening.last_event_id)
        );
        assert_eq!(sent.updated_at_ms, opening.updated_at_ms + 1, "sent once");
    }
    assert!(open_names(&test).await?.is_empty());

    replace_crate(&test, &record, (true, "Last words")).await?;
    process_materialization_batch(context).await?;
    drain_projection_queue(context).await?;
    assert_eq!(open_names(&test).await?, ["\"Last words\""]);
    assert!(newest_sent(&test).await?.public);
    Ok(())
}

// One holder learns of a closing before the opening that did not know it, the other one afterwards. A
// node that only lists the document has it closed in every order, until the next opening.
#[tokio::test]
async fn listing_follows_holders() -> Result<(), Box<dyn std::error::Error>> {
    let holders = [
        build_offline_context().await?,
        build_offline_context().await?,
    ];
    let record = built_document(&holders[0], "datasets/listed").await?;
    let closed = replace_crate(&holders[0], &record, (false, "Private words")).await?;
    process_materialization_batch(&holders[0].context).await?;
    let before = read_create_events(&holders[0], record.document_id).await?;
    deliver_changes(&holders[1].context, before).await;
    let mut other = SecondNode::join(&holders[0].context, &closed).await;
    let mut third = SecondNode::join(&holders[0].context, &closed).await;
    let closing = save_there(&mut other, &closed, (false, "Other private words")).await;
    let opening = save_there(&mut third, &closed, (true, "Open words")).await;
    let opening = made_by(78, later(opening, &closing.record));
    let mut refused = Vec::new();
    for (holder, changes) in [[&closing, &opening], [&opening, &closing]]
        .iter()
        .enumerate()
    {
        for change in changes {
            deliver_changes(&holders[holder].context, vec![(*change).clone()]).await;
            drain_projection_queue(&holders[holder].context).await?;
        }
        refused.push(newest_sent(&holders[holder]).await?);
    }
    assert_eq!(refused[0], refused[1], "both holders send the same");

    let next = replace_crate(&holders[0], &record, (true, "Last words")).await?;
    for (entries, open) in [
        (vec![&opening.record, &refused[0]], false),
        (vec![&refused[0], &opening.record], false),
        (vec![&opening.record, &refused[0], &next], true),
        (vec![&next, &refused[0], &opening.record], true),
    ] {
        let listing = build_offline_context().await?;
        for entry in entries {
            let received = RegistryUpsertPlan {
                node: None,
                primary_bytes: postcard::to_allocvec(entry)?,
                record: entry.clone(),
            };
            let applied = drive(PlanOperation::new(received), &listing.context).await?;
            assert_eq!(applied, PlacementOutcome::Accepted(()));
        }
        let read = DocumentRecordOperation::new(record.document_id);
        let listed = drive(read, &listing.context).await?;
        assert_eq!(listed.map(|entry| entry.public), Some(open));
    }
    Ok(())
}

// Another node closes the document and leaves the crate as it is. Whoever knows that can open it.
#[tokio::test]
async fn plain_closing_known() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/same-crate").await?;
    seed_group(&test, record.group_id).await?;
    let open = replace_crate(&test, &record, (true, "Open words")).await?;
    process_materialization_batch(context).await?;
    let mut other = SecondNode::join(context, &open).await;
    let closing = save_there(&mut other, &open, (false, "Open words")).await;
    deliver_changes(context, vec![closing]).await;
    assert!(open_names(&test).await?.is_empty());
    replace_crate(&test, &record, (true, "Open words")).await?;
    process_materialization_batch(context).await?;
    assert_eq!(open_names(&test).await?, ["\"Open words\""]);
    Ok(())
}

// The list of documents in memory may be older than the change that closed one of them. A query
// then does not show the crate that came with that change.
#[tokio::test]
async fn closed_crate_hidden() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let record = built_document(&test, "datasets/closed").await?;
    seed_group(&test, record.group_id).await?;
    replace_crate(&test, &record, (true, "Crate 1")).await?;
    process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(open_names(&test).await?, ["\"Crate 1\""]);

    replace_crate(&test, &record, (false, "Crate 2")).await?;
    process_materialization_batch(test.context.as_ref()).await?;
    let names = open_names(&test).await?;
    assert!(
        names.is_empty(),
        "read after the document closed: {names:?}"
    );
    Ok(())
}

// A node that handed a document over gets its entry, but no longer its changes. Once somebody opens
// the document, a query and a search there show the older text to nobody new.
#[tokio::test]
async fn handed_over_hidden() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let context = test.context.as_ref();
    let record = built_document(&test, "datasets/handed-over").await?;
    seed_group(&test, record.group_id).await?;
    let holder = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let mut config = test.config.clone();
    config.ensure_node(holder, RealmNodeKind::Server);
    config.placement_map.push(NodePlacementEntry {
        node_id: test.actor.node_id,
        location: String::new(),
        weight: 1,
        full: true,
        draining: false,
        labels: BTreeMap::new(),
    });
    assert_eq!(resolve_shard_holders(&config, &record.placement), [holder]);
    let row = (
        REALM_CONFIG_KEYSPACE,
        ByteView::from(*test.actor.realm_id.as_bytes()),
        ByteView::from(config.to_bytes(&test.actor)?),
    );
    aruna_runner::testing::write_entries(&context.storage_handle, vec![row]).await;

    let graph_iri = record.graph_iri.clone();
    let opened = MetadataRegistryRecord {
        public: true,
        updated_at_ms: record.updated_at_ms + 1,
        last_event_id: record.last_event_id.increment().expect("a later id"),
        ..record
    };
    let received = RegistryUpsertPlan {
        node: Some(test.actor.node_id),
        primary_bytes: postcard::to_allocvec(&opened)?,
        record: opened,
    };
    let applied = drive(PlanOperation::new(received), context).await?;
    assert_eq!(applied, PlacementOutcome::Accepted(()));

    let graph = context.graph_handle.as_ref().ok_or("a graph store")?;
    assert!(graph.contains_graph(graph_iri).await?);
    graph.flush_search_updates().await?;
    let names = open_names(&test).await?;
    let (stranger, asked) = ((test.actor.realm_id, None), ("Crate".to_string(), 5));
    let search = LocalSearchOperation::new(stranger, (None, None), asked, None);
    let hits = drive(search, context).await?;
    assert_eq!((names.len(), hits.len()), (0, 0), "{names:?}, {hits:?}");
    Ok(())
}

#[tokio::test]
async fn create_reduces_effects() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = mint_local_document(
        &test.config,
        &test.actor,
        group_id,
        "datasets/generated-fast-path",
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();
    let before = test
        .context
        .storage_handle
        .snapshot_metrics()
        .requests_total;

    let created = drive(
        CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
            actor: test.actor.clone(),
            group_id,
            document_id,
            document_path: "datasets/generated-fast-path".to_string(),
            public: true,
            payload: CreateDocumentPayload::Scaffold {
                name: "Generated Fast Path".to_string(),
                description: "Generated ids avoid duplicate foreground reads".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
        }),
        test.context.as_ref(),
    )
    .await?;

    let after = test
        .context
        .storage_handle
        .snapshot_metrics()
        .requests_total;

    assert_eq!(created.record.document_id, document_id);
    // Transaction start, the fence read of acceptance, path and realm config, the atomic
    // event/fence write, and commit.
    assert_eq!(after - before, 4);
    Ok(())
}

#[tokio::test]
async fn replay_repairs_create() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let document_path = "datasets/replay-repair";
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let event_id = Ulid::generate();
    let placement = test.placement(group_id, document_id, document_path);
    let record = MetadataRegistryRecord {
        realm_id: test.actor.realm_id,
        group_id,
        document_id,
        document_path: MetadataRegistryRecord::normalize_document_path(document_path),
        graph_iri: graph_iri.clone(),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &test.actor.realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement,
        holder_node_ids: vec![test.actor.node_id],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    let create_event = MetadataEventRecord {
        event_id,
        record: record.clone(),
        user_id: test.actor.user_id,
        node_id: test.actor.node_id,
        payload: MetadataEventPayload::Scaffold {
            name: "Replayed Dataset".to_string(),
            description: "Recovered from the metadata WAL".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        occurred_at_ms: 1,
    };
    let (key_space, key, value) = create_event_entry(&create_event)?;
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
        other => return Err(format!("unexpected create event write result: {other:?}").into()),
    }

    let before_replay = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await;
    assert!(matches!(
        before_replay,
        Err(GetDocumentError::DocumentNotFound)
    ));

    let replayed = replay_event_log(test.context.as_ref()).await?;
    assert_eq!(replayed, 1);
    let materialized = process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(materialized.processed, 1);

    let fetched = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await?;
    assert_eq!(fetched.record, record);
    assert!(fetched.jsonld.contains("Replayed Dataset"));
    assert!(fetched.jsonld.contains(&graph_iri));

    if let Some(net_handle) = &test.context.net_handle {
        net_handle.shutdown().await;
    }

    Ok(())
}

#[tokio::test]
async fn queue_recovers_create() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/scheduled-recovery",
        "Scheduled Recovery Dataset",
    );
    write_pending_event(&test, &create_event).await?;

    let before_recovery =
        drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert!(before_recovery.is_empty());

    schedule_projection_drain(test.context.as_ref(), Duration::ZERO).await?;
    let task_handle = TaskHandle::new();
    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    start_task_queues(
        test.context.clone(),
        task_handle.clone(),
        aruna_runner::jobs::runtime::JobsRuntime::new(),
        &shutdown,
    )
    .await;

    let report = task_handle.shutdown(Duration::from_secs(30)).await;
    assert!(report.drained(), "projection task did not drain");
    assert_eq!(
        iter_keyspace_count(&test, PENDING_PROJECTION_KEYSPACE).await?,
        0
    );
    let materialized = process_materialization_batch(test.context.as_ref()).await?;
    assert!(materialized.processed <= 1);
    assert_eq!(
        iter_keyspace_count(&test, MATERIALIZATION_JOB_KEYSPACE).await?,
        0
    );
    let fetched = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await?;
    assert_eq!(fetched.record, record);
    assert!(fetched.jsonld.contains("Scheduled Recovery Dataset"));
    Ok(())
}

#[tokio::test]
async fn marker_recovers_create() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/pending-marker-recovery",
        "Pending Marker Recovery Dataset",
    );
    write_pending_event(&test, &create_event).await?;
    assert!(projection_marker_exists(&test, document_id, create_event.event_id).await?);

    let drained = drain_projection_queue(test.context.as_ref()).await?;

    assert_eq!(drained.markers_examined, 1);
    assert_eq!(drained.projected, 1);
    assert!(!drained.has_more);
    assert!(!projection_marker_exists(&test, document_id, create_event.event_id).await?);
    let listed = drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert_eq!(listed, vec![record]);
    Ok(())
}

#[tokio::test]
async fn projection_deletes_marker() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/pending-marker-delete",
        "Pending Marker Delete Dataset",
    );
    write_pending_event(&test, &create_event).await?;

    project_logged_event(test.context.as_ref(), document_id, create_event.event_id).await?;

    assert!(!projection_marker_exists(&test, document_id, create_event.event_id).await?);
    let listed = drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert_eq!(listed, vec![record]);
    Ok(())
}

#[tokio::test]
async fn projected_replay_idempotent() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/idempotent-replay",
        "Idempotent Replay Dataset",
    );
    write_create_event(&test, &create_event).await?;

    let projected = replay_event_log(test.context.as_ref()).await?;
    assert_eq!(projected, 1);
    assert_eq!(
        iter_keyspace_count(&test, MATERIALIZATION_JOB_KEYSPACE).await?,
        1
    );

    let replayed_again = replay_event_log(test.context.as_ref()).await?;
    assert_eq!(replayed_again, 0);
    assert_eq!(
        iter_keyspace_count(&test, MATERIALIZATION_JOB_KEYSPACE).await?,
        1
    );

    let listed = drive(ListDocumentsOperation::new(group_id), test.context.as_ref()).await?;
    assert_eq!(listed, vec![record]);
    Ok(())
}

#[tokio::test]
async fn targeted_projection_repairs() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/targeted-projection",
        "Targeted Dataset",
    );
    let other_group_id = Ulid::generate();
    let other_document_id = Ulid::generate();
    let (_, other_create_event) = build_create_event(
        &test,
        other_group_id,
        other_document_id,
        "datasets/not-projected",
        "Unprojected Dataset",
    );
    write_create_event(&test, &create_event).await?;
    write_create_event(&test, &other_create_event).await?;

    project_logged_event(test.context.as_ref(), document_id, create_event.event_id).await?;
    let materialized = process_materialization_batch(test.context.as_ref()).await?;
    assert_eq!(materialized.processed, 1);

    let fetched = drive(
        GetDocumentOperation::new(group_id, document_id),
        test.context.as_ref(),
    )
    .await?;
    assert_eq!(fetched.record, record);
    assert!(fetched.jsonld.contains("Targeted Dataset"));

    let unprojected = drive(
        GetDocumentOperation::new(other_group_id, other_document_id),
        test.context.as_ref(),
    )
    .await;
    assert!(matches!(
        unprojected,
        Err(GetDocumentError::DocumentNotFound)
    ));

    if let Some(net_handle) = &test.context.net_handle {
        net_handle.shutdown().await;
    }

    Ok(())
}

#[tokio::test]
async fn replay_preserves_deletion() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/deleted-replay",
        "Deleted Replay Dataset",
    );
    write_create_event(&test, &create_event).await?;
    write_tombstone(&test, &record).await?;

    let replayed = replay_event_log(test.context.as_ref()).await?;

    assert_eq!(replayed, 0);
    assert_projection_absent(&test, &record).await?;
    Ok(())
}

#[tokio::test]
async fn projector_skips_tombstone() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/deleted-direct",
        "Deleted Direct Dataset",
    );
    write_tombstone(&test, &record).await?;

    let projected = project_create_events(
        test.context.as_ref(),
        vec![create_event],
        Some(test.actor.node_id),
    )
    .await?;

    assert_eq!(projected, 0);
    assert_projection_absent(&test, &record).await?;
    Ok(())
}

#[tokio::test]
async fn projector_cleans_registry() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_offline_context().await?;
    let group_id = Ulid::generate();
    let document_id = Ulid::generate();
    let (record, create_event) = build_create_event(
        &test,
        group_id,
        document_id,
        "datasets/deleted-repair",
        "Deleted Repair Dataset",
    );
    write_registry_rows(&test, &record).await?;
    let graph = test.context.graph_handle.as_ref().expect("graph store");
    let warm = cached_group(&test, group_id).await?;
    assert_eq!(warm, vec![record.clone()]);
    let cache = MetadataEffect::CacheRecords {
        records: vec![record.clone()],
        generation: None,
    };
    graph.run(cache).await;
    write_tombstone(&test, &record).await?;

    let projected = project_create_events(
        test.context.as_ref(),
        vec![create_event],
        Some(test.actor.node_id),
    )
    .await?;

    assert_eq!(projected, 0);
    assert_projection_absent(&test, &record).await?;
    let visible = cached_group(&test, group_id).await?;
    assert!(visible.is_empty());
    Ok(())
}

// The group's records in the registry cache, filling it when empty.
async fn cached_group(
    test: &TestContext,
    group_id: Ulid,
) -> Result<Vec<MetadataRegistryRecord>, Box<dyn std::error::Error>> {
    let registry = drive(RegistryReadOperation::new(), &test.context).await?;
    let in_group = registry.iter().filter(|record| record.group_id == group_id);
    Ok(in_group.cloned().collect())
}

fn build_create_event(
    test: &TestContext,
    group_id: Ulid,
    document_id: Ulid,
    document_path: &str,
    name: &str,
) -> (MetadataRegistryRecord, MetadataEventRecord) {
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let event_id = Ulid::generate();
    let placement = test.placement(group_id, document_id, document_path);
    let record = MetadataRegistryRecord {
        realm_id: test.actor.realm_id,
        group_id,
        document_id,
        document_path: MetadataRegistryRecord::normalize_document_path(document_path),
        graph_iri,
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &test.actor.realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement,
        holder_node_ids: vec![test.actor.node_id],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    let event = MetadataEventRecord {
        event_id,
        record: record.clone(),
        user_id: test.actor.user_id,
        node_id: test.actor.node_id,
        payload: MetadataEventPayload::Scaffold {
            name: name.to_string(),
            description: "Recovered from the metadata WAL".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        occurred_at_ms: 1,
    };
    (record, event)
}

async fn write_create_event(
    test: &TestContext,
    create_event: &MetadataEventRecord,
) -> Result<(), Box<dyn std::error::Error>> {
    let (key_space, key, value) = create_event_entry(create_event)?;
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
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected create event write result: {other:?}").into()),
    }
}

async fn write_pending_event(
    test: &TestContext,
    create_event: &MetadataEventRecord,
) -> Result<(), Box<dyn std::error::Error>> {
    let writes = create_projection_entries(create_event)?;
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected pending create event write result: {other:?}").into()),
    }
}

async fn projection_marker_exists(
    test: &TestContext,
    document_id: Ulid,
    event_id: Ulid,
) -> Result<bool, Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: PENDING_PROJECTION_KEYSPACE,
            key: pending_projection_key(document_id, event_id),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value.is_some()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected pending projection marker read: {other:?}").into()),
    }
}

async fn write_tombstone(
    test: &TestContext,
    record: &MetadataRegistryRecord,
) -> Result<GraphLifecycleRecord, Box<dyn std::error::Error>> {
    let lifecycle = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        record.updated_at_ms.saturating_add(1),
    );
    let (key_space, key, value) = graph_lifecycle_entry(&lifecycle)?;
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
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(lifecycle),
        other => Err(format!("unexpected lifecycle write result: {other:?}").into()),
    }
}

async fn write_registry_rows(
    test: &TestContext,
    record: &MetadataRegistryRecord,
) -> Result<(), Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes: registry_write_entries(record)?,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected registry batch write result: {other:?}").into()),
    }
}

async fn assert_projection_absent(
    test: &TestContext,
    record: &MetadataRegistryRecord,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(
        read_storage_value(
            test,
            METADATA_INDEX_KEYSPACE,
            metadata_registry_key(record.group_id, record.document_id),
        )
        .await?
        .is_none()
    );
    assert!(
        read_storage_value(
            test,
            DOCUMENT_INDEX_KEYSPACE,
            metadata_document_key(record.document_id),
        )
        .await?
        .is_none()
    );
    assert!(
        read_storage_value(
            test,
            METADATA_HOLDERS_KEYSPACE,
            metadata_registry_key(record.group_id, record.document_id),
        )
        .await?
        .is_none()
    );
    assert_eq!(iter_keyspace_count(test, SYNC_OUTBOX_KEYSPACE).await?, 0);
    assert_eq!(
        iter_keyspace_count(test, MATERIALIZATION_JOB_KEYSPACE).await?,
        0
    );
    let fetched = drive(
        GetDocumentOperation::new(record.group_id, record.document_id),
        test.context.as_ref(),
    )
    .await;
    assert!(matches!(fetched, Err(GetDocumentError::DocumentNotFound)));
    Ok(())
}

async fn read_storage_value(
    test: &TestContext,
    key_space: &'static str,
    key: aruna_core::types::Key,
) -> Result<Option<aruna_core::types::Value>, Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected storage read result: {other:?}").into()),
    }
}

async fn iter_keyspace_count(
    test: &TestContext,
    key_space: &'static str,
) -> Result<usize, Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: None,
            start: None,
            limit: 10,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => Ok(values.len()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected storage iter result: {other:?}").into()),
    }
}

async fn read_create_events(
    test: &TestContext,
    document_id: Ulid,
) -> Result<Vec<MetadataEventRecord>, Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: EVENT_LOG_KEYSPACE,
            prefix: Some(event_log_prefix(document_id)),
            start: None,
            limit: 10,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .map(|(_, value)| postcard::from_bytes(&value).map_err(Into::into))
            .collect(),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected storage event: {other:?}").into()),
    }
}

async fn build_context() -> Result<TestContext, Box<dyn std::error::Error>> {
    let metadata_dir = tempfile::tempdir()?;
    let storage_handle = MemoryStorage::open();
    let net_handle =
        NetHandle::new(aruna_runner::testing::local_net(), storage_handle.clone()).await?;
    let node_id = net_handle.node_id();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        None,
        aruna_rdf_graph::GraphOptions::default(),
    )?;
    storage_handle.install_metadata_indexes(metadata_dir.path());
    let actor = Actor {
        node_id,
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), RealmId([5u8; 32])),
        realm_id: RealmId([5u8; 32]),
    };
    let config = seed_realm_config(&storage_handle, &actor).await?;
    let context = Arc::new(DriverContext {
        storage_handle,
        net_handle: Some(net_handle),
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    Ok(TestContext {
        _metadata_dir: metadata_dir,
        actor,
        config,
        context,
    })
}

async fn build_offline_context() -> Result<TestContext, Box<dyn std::error::Error>> {
    let metadata_dir = tempfile::tempdir()?;
    let storage_handle = MemoryStorage::open();
    let realm_id = RealmId([6u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        None,
        aruna_rdf_graph::GraphOptions::default(),
    )?;
    storage_handle.install_metadata_indexes(metadata_dir.path());
    let actor = Actor {
        node_id,
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let config = seed_realm_config(&storage_handle, &actor).await?;
    let context = Arc::new(DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    Ok(TestContext {
        _metadata_dir: metadata_dir,
        actor,
        config,
        context,
    })
}

async fn seed_realm_config(
    storage: &aruna_storage::storage::handle::StorageHandle,
    actor: &Actor,
) -> Result<RealmConfigDocument, Box<dyn std::error::Error>> {
    let mut config = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    config.seed_default_placement();
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    config.seed_job_control(actor.node_id, 0);
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(*actor.realm_id.as_bytes()),
            value: ByteView::from(config.to_bytes(actor)?),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(config),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected realm config write event: {other:?}").into()),
    }
}
