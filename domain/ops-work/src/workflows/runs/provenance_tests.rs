//! Finalizes an ended run twice at once and with a fault at every storage call: its crate becomes
//! one document, and the run names it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use aruna_core::keyspaces::{CREATE_ACCEPTANCE_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::structs::execution::workflow_run::RunState;
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{run_between, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use serde_json::json;

use super::super::run::FinishRunOperation;
use super::super::tests::Runs;
use super::*;
use crate::workflows::tests::fixture_over;

/// Publishes the crate of an ended run.
struct Finalize;

fn over(context: &DriverContext) -> Runs {
    Runs::over(fixture_over(context.clone()))
}

/// The one run of the seeded store, read past its faults.
fn stored_run(context: &DriverContext) -> WorkflowRunRecord {
    let rows = MemoryStorage::rows(&context.storage_handle);
    let mut runs = rows
        .iter()
        .filter(|((space, _), _)| *space == WORKFLOW_RUN_KEYSPACE);
    let (_, value) = runs.next().expect("the run is stored");
    WorkflowRunRecord::from_bytes(value).unwrap()
}

async fn publish(context: &DriverContext) -> Result<WorkflowRunRecord, CatalogError> {
    let run_id = stored_run(context).run_id;
    let write = WriteProvenanceOperation::new(run_id, over(context).serving());
    drive(write, context).await
}

/// The documents this node accepted a create for.
fn documents(context: &DriverContext) -> Vec<Vec<u8>> {
    let rows = MemoryStorage::rows(&context.storage_handle).into_keys();
    rows.filter(|(space, _)| *space == CREATE_ACCEPTANCE_KEYSPACE)
        .map(|(_, key)| key.to_vec())
        .collect()
}

impl Scenario for Finalize {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        let options = GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory);
        let node = over(&test_context(storage.clone())).fixture.node;
        let graph = GraphHandle::open(files.join("meta"), node, None, storage.clone(), options);
        storage.install_metadata_indexes(files.join("meta"));
        let context = DriverContext {
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage)
        };
        over(&context).fixture.context
    }

    async fn seed(&self, context: &DriverContext) {
        let mut runs = over(context);
        runs.fixture.seed().await;
        runs.seed().await;
        let mut request = runs.request(None, json!({"message": "Hola"}));
        request.provenance_crate = true;
        let started = runs.start(&runs.fixture.alice, request).await.unwrap();
        let finish = FinishRunOperation::new(started.record.run_id, RunState::Succeeded, None);
        drive(finish, context).await.unwrap();
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let published = publish(context).await;
        published.map(|_| ()).map_err(|error| error.to_string())
    }

    /// The run's job is taken up again and finalizes the run again.
    async fn recover(&self, context: &DriverContext) {
        publish(context).await.unwrap();
    }

    async fn check(&self, context: &DriverContext, _files: &Path, _heard: bool) -> Vec<String> {
        let (run, documents) = (stored_run(context), documents(context));
        let named: Vec<_> = run
            .crate_document()
            .map(|id| id.to_bytes().to_vec())
            .into_iter()
            .collect();
        let status = run.provenance_status.as_deref();
        match documents == named && (status == Some(status::WRITTEN)) != named.is_empty() {
            true => Vec::new(),
            false => vec![format!(
                "{} documents for the status {status:?}",
                documents.len()
            )],
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalizing_survives_faults() {
    assert_sound(&Finalize).await;
}

// Whenever a second finalize runs all of its calls between two of the first, both end with the
// one document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalizes_share_document() {
    for at in 0.. {
        let files = tempfile::tempdir().unwrap();
        let context = Finalize.context(MemoryStorage::open(), files.path()).await;
        Finalize.seed(&context).await;
        let second = async {
            publish(&context).await.unwrap();
        };
        let first = publish(&context);
        let storage = &context.storage_handle;
        let Some(first) = run_between(storage, at, first, second).await else {
            assert!(at > 3, "the finalize reads, claims and creates");
            return;
        };
        let run = first.unwrap();
        assert_eq!(
            run.provenance_status.as_deref(),
            Some(status::WRITTEN),
            "call {at}"
        );
        let named = run.crate_document().expect("the document is named");
        assert_eq!(
            documents(&context),
            [named.to_bytes().to_vec()],
            "call {at}"
        );
        assert_eq!(stored_run(&context), run, "call {at}");
    }
}
