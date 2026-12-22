//! Tests that documents written by a killed child process are still readable after restart.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use crate::topology::{load_database, open_store};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::metadata::{MetadataEffect, MetadataEvent};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structured_id::StructuredId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_data::metadata::list_documents::ListDocumentsOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::send_metadata_effect;
use aruna_storage::storage::persistence::FjallPersistPolicy;
use aruna_test_harness::metadata::process_materialization_batch;
use aruna_test_harness::projection::replay_event_log;
use tempfile::TempDir;
use ulid::Ulid;

const CHILD_MODE_ENV: &str = "ARUNA_METADATA_RESTART_PERSISTENCE_CHILD";
const DATABASE_DIR_ENV: &str = "ARUNA_METADATA_RESTART_DATABASE_DIR";
const METADATA_PATH_ENV: &str = "ARUNA_METADATA_RESTART_METADATA_PATH";
const CHILD_TEST_NAME: &str = "restart_regime::restart_persistence::child_writes_flushes";

#[tokio::test]
async fn restart_persists_flush() -> Result<(), Box<dyn std::error::Error>> {
    let storage_dir = TempDir::new()?;
    let metadata_dir = TempDir::new()?;

    let output = Command::new(env::current_exe()?)
        .arg("--ignored")
        .arg("--exact")
        .arg(CHILD_TEST_NAME)
        .arg("--nocapture")
        .env(CHILD_MODE_ENV, "1")
        .env(DATABASE_DIR_ENV, storage_dir.path())
        .env(METADATA_PATH_ENV, metadata_dir.path())
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "metadata restart child failed with {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }

    let (context, _actor, _config) = build_context(storage_dir.path(), metadata_dir.path())?;

    // The child mints a structured document id at create time, so the parent
    // rediscovers it from the persisted registry rather than assuming a fixed id.
    let documents = drive(ListDocumentsOperation::new(group_id()), context.as_ref()).await?;
    let record = documents
        .first()
        .ok_or("no metadata document survived the restart")?;
    let document_id = record.document_id;
    let graph_iri = record.graph_iri.clone();
    assert_graph_exists(&context, &graph_iri).await?;

    let document = drive(
        GetDocumentOperation::new(group_id(), document_id),
        context.as_ref(),
    )
    .await?;
    assert_eq!(document.record.document_id, document_id);
    assert_eq!(document.record.graph_iri, graph_iri);
    assert!(document.jsonld.contains(document_name()));
    assert!(document.jsonld.contains(&document.record.graph_iri));

    Ok(())
}

#[tokio::test]
#[ignore = "spawned by restart_persists_flush"]
async fn child_writes_flushes() -> Result<(), Box<dyn std::error::Error>> {
    if env::var(CHILD_MODE_ENV).ok().as_deref() != Some("1") {
        return Ok(());
    }

    let storage_path = child_path(DATABASE_DIR_ENV)?;
    let metadata_path = child_path(METADATA_PATH_ENV)?;
    let (context, actor, config) = build_context(&storage_path, &metadata_path)?;
    seed_realm_config(&context, &actor, &config).await?;
    create_materialized_document(&context, actor, &config).await?;
    context
        .graph_handle
        .as_ref()
        .expect("graph handle installed")
        .flush_persistence()
        .await?;
    context.storage_handle.sync_all().await?;

    std::process::exit(0);
}

async fn create_materialized_document(
    context: &Arc<DriverContext>,
    actor: Actor,
    config: &RealmConfigDocument,
) -> Result<(), Box<dyn std::error::Error>> {
    let document_id = mint_local_document(
        config,
        &actor,
        group_id(),
        "datasets/restart-persistence",
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();
    let created = drive(
        CreateDocumentOperation::new(CreateDocumentConfig {
            actor,
            group_id: group_id(),
            document_id,
            document_path: "datasets/restart-persistence".to_string(),
            public: true,
            payload: CreateDocumentPayload::Scaffold {
                name: document_name().to_string(),
                description: "Restart persistence contract".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
        }),
        context.as_ref(),
    )
    .await?;
    assert_eq!(created.record.document_id, document_id);

    let replayed = replay_event_log(context.as_ref()).await?;
    assert_eq!(replayed, 1);
    let materialized = process_materialization_batch(context.as_ref()).await?;
    assert_eq!(materialized.processed, 1);
    assert!(!materialized.has_more_due);

    Ok(())
}

async fn assert_graph_exists(
    context: &Arc<DriverContext>,
    graph_iri: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let contains = MetadataEffect::ContainsGraph {
        graph_iri: graph_iri.to_string(),
    };
    match send_metadata_effect(context, contains).await {
        Event::Metadata(MetadataEvent::ContainsGraphResult { exists: true, .. }) => Ok(()),
        Event::Metadata(MetadataEvent::ContainsGraphResult { exists: false, .. }) => {
            Err("metadata graph was not restored after reopen".into())
        }
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
        other => Err(format!("unexpected contains-graph event: {other:?}").into()),
    }
}

fn build_context(
    storage_path: &Path,
    metadata_path: &Path,
) -> Result<(Arc<DriverContext>, Actor, RealmConfigDocument), Box<dyn std::error::Error>> {
    let storage_handle = open_store(
        storage_path.to_str().ok_or("invalid storage path")?,
        FjallPersistPolicy::SyncAll,
    )?;
    let actor = actor();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_path,
        actor.node_id,
        None,
        None,
        aruna_rdf_graph::GraphOptions::default()
            .with_search_storage(aruna_rdf_graph::MetadataSearchStorage::Disk)
            .with_database(load_database())
            .with_sync_all(true),
    )?;
    storage_handle.install_metadata_indexes(metadata_path);
    let mut config = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    config.seed_default_placement();
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    // Persistent-id minting needs a job-control binding served by this node.
    config.seed_job_control(actor.node_id, 0);
    Ok((
        Arc::new(DriverContext {
            storage_handle,
            net_handle: None,
            blob_handle: None,
            graph_handle: Some(graph_handle),
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        actor,
        config,
    ))
}

async fn seed_realm_config(
    context: &Arc<DriverContext>,
    actor: &Actor,
    config: &RealmConfigDocument,
) -> Result<(), Box<dyn std::error::Error>> {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: (*actor.realm_id.as_bytes()).into(),
            value: config.to_bytes(actor)?.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected realm config write event: {other:?}").into()),
    }
}

fn child_path(name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    env::var_os(name)
        .map(PathBuf::from)
        .ok_or_else(|| format!("missing {name}").into())
}

fn actor() -> Actor {
    let realm_id = RealmId([9u8; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(9, 3), realm_id),
        realm_id,
    }
}

fn group_id() -> Ulid {
    Ulid::from_parts(9, 1)
}

fn document_name() -> &'static str {
    "Restart Persistence Dataset"
}
