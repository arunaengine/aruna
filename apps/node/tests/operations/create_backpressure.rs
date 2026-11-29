//! Ignored probe that times metadata creates with the materialization drains idle and active.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna::tasks::incoming::restore::start_task_queues;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structured_id::StructuredId;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::projection::project_logged_events;
use tempfile::TempDir;
use ulid::Ulid;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const WRITERS: usize = 96;
const PER_WRITER: usize = 64;
const PROJECTION_BATCH: usize = 16;

struct ProbeNode {
    _temp_dir: TempDir,
    context: Arc<DriverContext>,
}

async fn spawn_probe_node(with_drains: bool) -> Result<ProbeNode, BoxError> {
    let temp_dir = tempfile::tempdir()?;
    let storage = FjallStorage::open(
        temp_dir
            .path()
            .join("fjall")
            .to_str()
            .ok_or("invalid storage path")?,
    )?;
    let node_id = iroh::SecretKey::generate().public();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        temp_dir.path().join("metadata"),
        node_id,
        None,
        None,
        aruna_rdf_graph::GraphOptions::default(),
    )?;
    storage.install_metadata_indexes(temp_dir.path().join("metadata"));
    let task_handle = with_drains.then(TaskHandle::new);
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: task_handle.clone(),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    if let Some(task_handle) = task_handle {
        let shutdown = aruna_scheduler::shutdown::Shutdown::new();
        start_task_queues(
            context.clone(),
            task_handle,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
            &shutdown,
        )
        .await;
    }
    Ok(ProbeNode {
        _temp_dir: temp_dir,
        context,
    })
}

fn scaffold_payload(writer: usize, index: usize) -> CreateDocumentPayload {
    CreateDocumentPayload::Scaffold {
        name: format!("Probe Dataset {writer}-{index}"),
        description: "Create backpressure probe".to_string(),
        date_published: "2026-06-11".to_string(),
        license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
    }
}

fn rocrate_payload(document_id: Ulid) -> CreateDocumentPayload {
    let jsonld = format!(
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
      "name": "Probe Crate {document_id}",
      "description": "Create backpressure probe crate",
      "datePublished": "2026-06-11",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    }}
  ]
}}"#
    );
    CreateDocumentPayload::RoCrate { jsonld }
}

async fn run_writer(
    realm_id: RealmId,
    group_id: GroupId,
    writer: usize,
    context: Arc<DriverContext>,
    config: Arc<RealmConfigDocument>,
) -> Result<Vec<Duration>, BoxError> {
    let node_id = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let actor = Actor {
        node_id,
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let mut latencies = Vec::with_capacity(PER_WRITER);
    let mut batch = Vec::new();
    for index in 0..PER_WRITER {
        let document_path = format!("datasets/probe-{writer}-{index}");
        let document_id = mint_local_document(
            &config,
            &actor,
            group_id,
            &document_path,
            &mut crate::fresh_ids(),
            aruna_core::time::unix_timestamp_millis(),
        )?
        .as_ulid();
        let payload = if index % 2 == 0 {
            scaffold_payload(writer, index)
        } else {
            rocrate_payload(document_id)
        };
        let started = Instant::now();
        let created = drive(
            CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
                actor: actor.clone(),
                group_id,
                document_id,
                document_path,
                public: true,
                payload,
            }),
            context.as_ref(),
        )
        .await
        .map_err(|error| format!("create failed writer={writer} index={index}: {error:?}"))?;
        latencies.push(started.elapsed());
        batch.push((created.record.document_id, created.event_id));
        if batch.len() >= PROJECTION_BATCH {
            project_logged_events(context.as_ref(), batch.drain(..))
                .await
                .map_err(|error| format!("projection failed: {error:?}"))?;
        }
    }
    if !batch.is_empty() {
        project_logged_events(context.as_ref(), batch)
            .await
            .map_err(|error| format!("projection failed: {error:?}"))?;
    }
    Ok(latencies)
}

async fn run_phase(label: &str, with_drains: bool) -> Result<(), BoxError> {
    let node = spawn_probe_node(with_drains).await?;
    let realm_id = RealmId([55u8; 32]);
    let group_id = Ulid::generate();

    // The writers create on node [9; 32]; seed a realm config that provisions the
    // metadata binding and makes that node a holder so the minted ids resolve.
    let writer_node = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let seed_actor = Actor {
        node_id: writer_node,
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.seed_default_placement();
    config.ensure_node(writer_node, RealmNodeKind::Server);
    config.seed_job_control(writer_node, 0);
    node.context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE.to_string(),
            key: (*realm_id.as_bytes()).into(),
            value: config.to_bytes(&seed_actor)?.into(),
            txn_id: None,
        })
        .await;
    let config = Arc::new(config);

    let started = Instant::now();
    let mut handles = Vec::with_capacity(WRITERS);
    for writer in 0..WRITERS {
        let context = node.context.clone();
        let config = config.clone();
        handles.push(tokio::spawn(async move {
            run_writer(realm_id, group_id, writer, context, config).await
        }));
    }
    let mut latencies = Vec::with_capacity(WRITERS * PER_WRITER);
    for handle in handles {
        latencies.extend(handle.await??);
    }
    let elapsed = started.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let ops = latencies.len() as f64 / elapsed;
    let percentile = |fraction: f64| {
        let index = ((latencies.len() - 1) as f64 * fraction).round() as usize;
        latencies[index].as_secs_f64() * 1_000.0
    };
    println!(
        "{label}: creates={} elapsed={elapsed:.3}s ops_per_sec={ops:.1} p50={:.2}ms p95={:.2}ms p99={:.2}ms",
        latencies.len(),
        percentile(0.50),
        percentile(0.95),
        percentile(0.99),
    );
    Ok(())
}

#[test]
#[ignore]
fn create_backpressure_probe() -> Result<(), BoxError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run_phase("drains_idle", false))?;
    runtime.block_on(run_phase("drains_active", true))?;
    runtime.shutdown_timeout(Duration::from_secs(10));
    Ok(())
}
