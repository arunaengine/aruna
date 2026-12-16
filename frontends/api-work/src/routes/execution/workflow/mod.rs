//! Serves the workflow registry and the tool catalog: handlers check transport input, run the
//! registry operations and map their errors to responses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod edam;
pub mod events;
pub mod plan;
pub mod registry;
pub mod reports;
pub mod run_wire;
pub mod runs;
pub mod tasks;
pub mod tools;
pub mod versions;
pub mod wes;
pub mod wire;

use std::sync::Arc;

use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::workflow::WorkflowError;
use aruna_ops_work::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};
use aruna_ops_work::workflows::CatalogError;
use aruna_ops_work::workflows::import::{GitInput, ObjectsInput, SourceInput};
use aruna_ops_work::workflows::runs::admit::RunRequest;
use aruna_runner::driver::drive;
use ulid::Ulid;
use utoipa_axum::router::OpenApiRouter;

use crate::error::ServerError;
use crate::server::state::ServerState;
use wire::{GitSourceBody, ObjectsSourceBody, WorkflowSourceBody};

/// Items of a page when the caller names no limit.
const DEFAULT_LIMIT: usize = 50;
/// The most items one page holds.
const MAX_LIMIT: usize = 500;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    registry::router()
        .merge(versions::router())
        .merge(tools::router())
        .merge(edam::router())
        .merge(plan::router())
        .merge(runs::router())
        .merge(tasks::router())
        .merge(reports::router())
        .merge(events::router())
        .merge(wes::router())
}

fn limit(asked: Option<usize>) -> usize {
    asked.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT)
}

fn ulid(text: &str, name: &str) -> Result<Ulid, ServerError> {
    Ulid::from_string(text)
        .map_err(|_| ServerError::BadRequestReason(format!("{name} is not a ULID")))
}

/// A version number of the path; one that is no number names no version.
fn version_number(text: &str) -> Result<u32, ServerError> {
    text.parse().map_err(|_| ServerError::NotFound)
}

fn catalog_error(error: CatalogError) -> ServerError {
    match error {
        CatalogError::NotFound => ServerError::NotFound,
        CatalogError::Forbidden => ServerError::Forbidden,
        CatalogError::FeatureOff(feature, resolved) => ServerError::FeatureOff(feature, resolved),
        CatalogError::Invalid(message) => ServerError::BadRequestReason(message),
        CatalogError::Unsupported(message) => ServerError::NotSupported(message),
        CatalogError::Conflict(message) | CatalogError::Capacity(message) => {
            ServerError::Conflict(message)
        }
        CatalogError::Unavailable(message) => ServerError::ServiceUnavailableReason(message),
        CatalogError::Coordinator(WorkflowError::Refused(refusal)) => {
            ServerError::BadRequestReason(refusal.to_string())
        }
        CatalogError::Coordinator(error) => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        CatalogError::Storage(message) => ServerError::InternalError(message.into()),
        CatalogError::Io(error) => ServerError::InternalError(error.to_string().into()),
    }
}

/// Refuses a run whose output is a table bucket once the run's group owns that bucket and the
/// caller may write it; the run answers a bucket of another group as a missing one.
async fn refuse_table_output(
    state: &ServerState,
    auth: &AuthContext,
    request: &RunRequest,
) -> Result<(), ServerError> {
    let Some(output) = &request.output else {
        return Ok(());
    };
    let writer = Some(OutputWriter::submitter(auth.clone()));
    let scope = (request.group_id, state.get_node_id());
    let owner = OutputAccessOperation::new(writer, scope, &output.bucket);
    match drive(owner, &state.get_ctx()).await {
        Ok(_) => crate::routes::iceberg::refuse_table(state, &output.bucket).await,
        Err(OutputAccessError::NotFound(_) | OutputAccessError::Denied { .. }) => Ok(()),
        Err(error) => Err(ServerError::InternalError(error.to_string().into())),
    }
}

fn git_input(git: GitSourceBody) -> GitInput {
    GitInput {
        url: git.url,
        revision: git.revision,
        path: git.path,
        entrypoint: git.entrypoint,
    }
}

fn objects_input(objects: ObjectsSourceBody) -> Result<ObjectsInput, ServerError> {
    let node_id = match objects.node_id.as_deref() {
        Some(node) => Some(
            node.parse()
                .map_err(|_| ServerError::BadRequestReason("node_id is no node id".into()))?,
        ),
        None => None,
    };
    Ok(ObjectsInput {
        bucket: objects.bucket,
        prefix: objects.prefix,
        keys: objects.keys,
        node_id,
        entrypoint: objects.entrypoint,
    })
}

/// The domain source of a request body, with file contents decoded.
pub(crate) fn source_input(source: WorkflowSourceBody) -> Result<SourceInput, ServerError> {
    Ok(match source {
        WorkflowSourceBody::UweYaml(text) => SourceInput::UweYaml(text),
        WorkflowSourceBody::Wir(document) => SourceInput::Wir(document),
        WorkflowSourceBody::Upload(upload) => SourceInput::Upload {
            files: (upload.files.into_iter().map(wire::SourceFileBody::decoded))
                .collect::<Result<_, _>>()?,
            entrypoint: upload.entrypoint,
        },
        WorkflowSourceBody::Objects(objects) => SourceInput::Objects(objects_input(objects)?),
        WorkflowSourceBody::Git(git) => SourceInput::Git(git_input(git)),
    })
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
#[path = "runs_tests.rs"]
mod runs_tests;
