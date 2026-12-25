//! Admits query jobs: each is planned on this node, its spec stored beside its output and every
//! input staged exactly. SQL jobs are admitted here, table jobs beside the other table routes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::query::{JobPlan, QueryOutput, QueryTask};
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::job::input::{
    CollisionPolicy, ComputeResources, ExecutionSpec, InputMode, InputSelection, InputSource,
    OutputDestination, OutputSelection,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{group_permission_path, object_permission_path};
use aruna_core::structs::storage::table_job::TableJob;
use axum::Extension;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::query::{PlanReads, TableSource, admit_tables, readable_bucket, run_planning};
use crate::auth::{RealmAuth, ValidatedBearer, ensure_permission, permission_granted};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::jobs::{JobRequestError, RealmSubmit, submit_realm};
use crate::routes::iceberg::refuse_table;
use crate::routes::storage::writes::store_stream;
use crate::server::state::ServerState;
use aruna_core::structs::identity::features::Feature;
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_work::jobs::output_access::{OutputAccessError, OutputAccessOperation, OutputWriter};

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(submit_sql_job))
}

/// The spec file a job reads, stored beside its output and mounted exactly.
const SPEC_FILE: &str = "job-spec.json";
const SPEC_PATH: &str = "/query/spec.json";
/// Where the node image keeps the binary a job runs as `aruna query-job`.
const NODE_BINARY: &str = "/run/aruna";
const OUTPUT_DIR: &str = "/query/out/";
pub(super) const TARGET_BYTES: u64 = 128 << 20;

/// What the job's container may use; the backend's defaults fill what is absent.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct JobResources {
    pub cpu_cores: Option<u32>,
    pub ram_bytes: Option<u64>,
    pub max_walltime_ms: Option<u64>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlJobRequest {
    /// The bucket every table is read from.
    pub bucket: String,
    /// One read-only `SELECT`, `WITH` or `EXPLAIN` statement.
    pub sql: String,
    /// The table names the statement may use: tabular files (key or prefix and format), or Iceberg
    /// tables.
    pub tables: BTreeMap<String, TableSource>,
    /// An ordinary bucket on this node the caller may write; the job's group is its group.
    pub output_bucket: String,
    /// The key prefix the result files land below; `_query_results/<id>/` by default.
    pub output_prefix: Option<String>,
    #[serde(default)]
    pub resources: JobResources,
}

/// An admitted query job.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct QueryJobAccepted {
    pub job_id: String,
    pub state: String,
    /// Where the job's files land: the results of a SQL job, the waiting files of a table job.
    pub output_bucket: String,
    pub output_prefix: String,
}

/// One job to submit once planned.
pub(super) struct Draft {
    pub(super) group_id: Ulid,
    pub(super) name: String,
    pub(super) output: JobOutput,
    pub(super) table: Option<TableJob>,
    pub(super) target_node_id: Option<NodeId>,
    pub(super) resources: JobResources,
}

/// Where a job writes: its output bucket and the key prefix below it.
#[derive(Clone, Debug)]
pub(super) struct JobOutput {
    pub(super) bucket: String,
    pub(super) prefix: String,
}

fn job_error(error: JobRequestError) -> ServerError {
    ServerError::from(error)
}

/// An ordinary bucket of `group_id` on this node the caller may write and the node may read.
pub(super) async fn output_bucket(
    state: &ServerState,
    auth: &AuthContext,
    group_id: Ulid,
    bucket: &str,
) -> ServerResult<()> {
    // The run's own check, made here as well so a refused caller gets nothing planned or stored.
    // It comes first, so another group's bucket answers as a missing one, whatever its kind.
    let writer = OutputWriter::submitter(auth.clone());
    let check = OutputAccessOperation::new(Some(writer), (group_id, state.get_node_id()), bucket);
    let checked = aruna_runner::driver::drive(check, state.get_ctx().as_ref()).await;
    checked.map_err(|error| match error {
        OutputAccessError::NotFound(_) => ServerError::NotFound,
        error => job_error(JobRequestError::from_submit(error.into())),
    })?;
    refuse_table(state, bucket).await?;
    readable_bucket(state, bucket).await?;
    Ok(())
}

/// A node of the realm with no executor would never run a job pinned to it.
pub(super) fn executor_here(state: &ServerState) -> ServerResult<()> {
    let context = state.get_ctx();
    let offers = context
        .compute_handle
        .as_ref()
        .map(|registry| registry.offers());
    match offers.is_some_and(|offers| !offers.is_empty()) {
        true => Ok(()),
        false => Err(ServerError::Refused(
            StatusCode::CONFLICT,
            "no_executor",
            "the table's node has no executor for table jobs".to_string(),
        )),
    }
}

/// Stores the planned spec, mounts it and every input exactly, and submits the job.
pub(super) async fn submit(
    state: &ServerState,
    (auth, bearer): (&AuthContext, Option<ValidatedBearer>),
    mut draft: Draft,
    planned: QueryOutput,
) -> ServerResult<QueryJobAccepted> {
    let QueryOutput::Planned {
        spec,
        inputs,
        base_snapshot_id,
        replaced,
    } = planned
    else {
        return Err(ServerError::InternalError(
            "the plan was not answered".into(),
        ));
    };
    let JobOutput { bucket, prefix } = draft.output.clone();
    let info = crate::lookup::bucket_info(state, &bucket).await?;
    let key = format!("{prefix}{SPEC_FILE}");
    let mut selections = vec![InputSelection {
        source: InputSource::S3 {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: SPEC_FILE.to_string(),
        mode: InputMode::ExactReference,
        container_path: Some(SPEC_PATH.to_string()),
        name: None,
        description: None,
    }];
    for input in inputs {
        let mode = match input.version_id {
            Some(_) => InputMode::ExactReference,
            None => InputMode::Snapshot,
        };
        selections.push(InputSelection {
            source: InputSource::S3 {
                bucket: input.bucket,
                key: input.key,
                version_id: input.version_id,
            },
            source_node_id: None,
            dest_key: format!("f{}", input.index),
            mode,
            container_path: Some(format!("/query/f{}", input.index)),
            name: None,
            description: None,
        });
    }
    let table_job = draft.table.take().map(|mut job| {
        (job.base_snapshot_id, job.replaced) = (base_snapshot_id, replaced);
        job
    });
    let mut job = job_spec(&draft, "", selections, BTreeMap::new());
    job.table_job = table_job;
    // A restricted caller's scope and the spec file's own key are checked before it is stored.
    if auth.path_restrictions.is_some() {
        let extras = aruna_core::request_policy::PolicyRequestExtras::rest();
        let scoped = crate::jobs::restricted_scope(state, auth, &job, None, extras).await;
        scoped.map_err(job_error)?;
    }
    let (realm, node) = (state.get_realm_id(), state.get_node_id());
    let spec_path = object_permission_path(realm, info.group_id, node, &bucket, &key);
    ensure_permission(state, auth, spec_path, Permission::WRITE).await?;
    let image = state.query_image().ok_or_else(|| {
        ServerError::ServiceUnavailableReason("this node has no query job image".into())
    })?;
    job.image = image.to_string();
    let size = spec.len() as u64;
    let body = futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from(spec))]);
    let body = (BackendStream::new(body), Some(size));
    let target = (bucket.as_str(), key.as_str());
    let stored = store_stream(
        state,
        auth,
        &info,
        target,
        body,
        (HashMap::new(), true),
        |op| op,
    );
    let stored_version = stored.await?.version_id;
    if let Some(InputSource::S3 { version_id, .. }) = job.inputs.first_mut().map(|i| &mut i.source)
    {
        *version_id = Some(stored_version.to_string());
    }
    let spec = job;
    let realm = RealmSubmit {
        idempotency_key: None,
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
    };
    let accepted = match submit_realm(state, auth, bearer, spec, realm).await {
        Ok(accepted) => accepted,
        Err(error) => {
            let error = job_error(error);
            // A refusal for good leaves no spec behind, so a retry with the same prefix works.
            if error.status_code().is_client_error() {
                let spec = SpecVersion {
                    info: &info,
                    bucket: bucket.as_str(),
                    key: key.as_str(),
                    version_id: stored_version,
                };
                remove_spec(state, auth, spec).await;
            }
            return Err(error);
        }
    };
    Ok(QueryJobAccepted {
        job_id: accepted.job_id.to_string(),
        state: accepted.state,
        output_bucket: bucket,
        output_prefix: prefix,
    })
}

/// The compute spec of a planned job: `inputs` mounted exactly, the node binary run on the spec
/// file, and the output folder captured below the draft's output prefix.
fn job_spec(
    draft: &Draft,
    image: &str,
    inputs: Vec<InputSelection>,
    tags: BTreeMap<String, String>,
) -> ExecutionSpec {
    let JobOutput { bucket, prefix } = draft.output.clone();
    let env = BTreeMap::from([
        ("ARUNA_QUERY_INPUTS".to_string(), "/".to_string()),
        ("ARUNA_QUERY_OUTPUT".to_string(), OUTPUT_DIR.to_string()),
    ]);
    ExecutionSpec {
        group_id: draft.group_id,
        name: Some(draft.name.clone()),
        description: None,
        tags,
        image: image.to_string(),
        entrypoint: Some(vec![NODE_BINARY.to_string()]),
        command: vec!["query-job".to_string(), SPEC_PATH.to_string()],
        workdir: None,
        env,
        resources: ComputeResources {
            cpu_cores: draft.resources.cpu_cores,
            ram_bytes: draft.resources.ram_bytes,
            disk_bytes: None,
            max_walltime_ms: draft.resources.max_walltime_ms,
            preemptible: false,
            gpus: None,
        },
        executor_constraint: None,
        backend: None,
        inputs,
        file_outputs: vec![OutputSelection {
            container_path: format!("{OUTPUT_DIR}*"),
            path_prefix: Some(OUTPUT_DIR.to_string()),
            destination_node_id: None,
            destination: OutputDestination::S3 {
                bucket,
                key: prefix,
            },
            name: None,
            description: None,
        }],
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: CollisionPolicy::Reject,
        target_node_id: draft.target_node_id,
        table_job: None,
    }
}

/// The stored spec version of one job, in its workspace.
struct SpecVersion<'a> {
    info: &'a aruna_core::structs::storage::blob::BucketInfo,
    bucket: &'a str,
    key: &'a str,
    version_id: Ulid,
}

/// Deletes exactly the stored spec version of a refused job; best effort.
async fn remove_spec(state: &ServerState, auth: &AuthContext, spec: SpecVersion<'_>) {
    let delete = DeleteObjectOperation::new(DeleteObjectInput {
        bucket: spec.bucket.to_string(),
        key: spec.key.to_string(),
        version_id: Some(spec.version_id),
        group_id: spec.info.group_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        deleted_by: auth.user_id,
    })
    .with_restrictions(auth.path_restrictions.clone());
    if let Err(error) = aruna_runner::driver::drive(delete, state.get_ctx().as_ref()).await {
        let (bucket, key) = (spec.bucket, spec.key);
        tracing::warn!(%bucket, %key, %error, "A refused job's spec file stays");
    }
}

pub(super) fn job_prefix() -> String {
    format!(
        "_query_jobs/{}/",
        Ulid::generate().to_string().to_lowercase()
    )
}

/// The caller may start a run in the group: WRITE on it, and runs are on for it, checked
/// before anything is planned or stored.
pub(super) async fn group_write(
    state: &ServerState,
    auth: &AuthContext,
    group_id: Ulid,
) -> ServerResult<()> {
    let path = group_permission_path(state.get_realm_id(), group_id, state.get_node_id());
    ensure_permission(state, auth, path, Permission::WRITE).await?;
    crate::features::require(state, Feature::Runs, Some(group_id)).await
}

#[utoipa::path(
    post,
    path = "/data/sql/jobs",
    tag = "data/tables",
    summary = "Run SQL as a compute job",
    description = r#"Runs one read-only statement as a compute job and writes its rows as Parquet files.

**Authentication**: realm bearer token with READ on every table, WRITE on the output bucket and
WRITE on its group.

**Behavior**
- The statement is planned on this node: every file it reads, Iceberg snapshots by the files they
  reach, is captured at admission and staged into the job, so a later change does not move it.
- The job runs `aruna query-job` from the node's digest-pinned image; the result files land below
  `output_prefix` with the job's spec.
- A `vault_locked` bucket is refused.
- An output bucket that is missing, or whose group the caller may neither write nor read, is not
  found; a table bucket as the output is refused with `table_bucket`."#,
    request_body(content = SqlJobRequest, example = json!({
        "bucket": "sensors",
        "sql": "SELECT site, count(*) AS n FROM readings GROUP BY site",
        "tables": { "readings": { "table": "lab.readings" } },
        "output_bucket": "results"
    })),
    responses(
        (status = 202, description = "The admitted job", body = QueryJobAccepted, example = json!({
            "job_id": "01JMPRT0123456789ABCDEFGHJ",
            "state": "queued",
            "output_bucket": "results",
            "output_prefix": "_query_results/01jmprt0123456789abcdefghk/"
        })),
        (status = 400, description = "The request or a table is not valid, or a placement rule refuses the job's query file (`placement_policy_denied`)", body = ErrorResponse),
        (status = 403, description = "A permission is missing or a bucket is vault locked", body = ErrorResponse),
        (status = 404, description = "The output bucket is missing or the caller has neither WRITE nor READ on its group", body = ErrorResponse),
        (status = 409, description = "The output bucket is a table bucket, its storage or the group's quota is full, the group is being deleted, or a prefix of a distributed bucket is named as a table", body = ErrorResponse),
        (status = 503, description = "This node runs no query workers or has no job image, or the output bucket takes no writes right now", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn submit_sql_job(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    JsonBody(request): JsonBody<SqlJobRequest>,
) -> ServerResult<(StatusCode, Json<QueryJobAccepted>)> {
    let output = crate::lookup::bucket_info(&state, &request.output_bucket).await?;
    let written = group_write(&state, &auth, output.group_id).await;
    // A caller refused the group's WRITE who cannot read the group either gets the answer of a
    // missing bucket; READ is asked only then, as a request policy may deny it to a writer.
    if matches!(written, Err(ServerError::Forbidden)) {
        let (realm, node) = (state.get_realm_id(), state.get_node_id());
        let group = group_permission_path(realm, output.group_id, node);
        if !permission_granted(&state, &auth, group, Permission::READ).await? {
            return Err(ServerError::NotFound);
        }
    }
    written?;
    output_bucket(&state, &auth, output.group_id, &request.output_bucket).await?;
    let admitted = admit_tables(&state, &auth, &request.bucket, &request.tables).await?;
    let plan = JobPlan::Sql {
        sql: request.sql,
        tables: admitted.tables,
    };
    let reads = vec![PlanReads {
        info: admitted.info,
        incarnation: admitted.incarnation,
        bucket: request.bucket.clone(),
        reach: admitted.keys,
    }];
    let task = QueryTask::PlanJob {
        node_id: state.get_node_id(),
        plan,
    };
    let planned = run_planning(&state, (&auth, bearer.as_ref()), reads, task).await?;
    let id = Ulid::generate().to_string().to_lowercase();
    let prefix = request
        .output_prefix
        .unwrap_or(format!("_query_results/{id}/"));
    let prefix = format!("{}/", prefix.trim_end_matches('/'));
    let draft = Draft {
        group_id: output.group_id,
        name: "SQL job".to_string(),
        output: JobOutput {
            bucket: request.output_bucket,
            prefix,
        },
        table: None,
        target_node_id: None,
        resources: request.resources,
    };
    let accepted = submit(&state, (&auth, bearer), draft, planned).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft() -> Draft {
        Draft {
            group_id: Ulid::from_parts(1, 1),
            name: "SQL job".to_string(),
            output: JobOutput {
                bucket: "results".to_string(),
                prefix: "_query_results/a/".to_string(),
            },
            table: None,
            target_node_id: None,
            resources: JobResources::default(),
        }
    }

    #[test]
    fn runs_image_binary() {
        // The job runs the binary the node image starts, by the path the image installs it at.
        let dockerfile = include_str!("../../../../../Dockerfile");
        let started = dockerfile
            .lines()
            .find_map(|line| line.strip_prefix("CMD [ \""));
        let binary = started.and_then(|rest| rest.split('"').next()).unwrap();
        let spec = job_spec(&draft(), "query@sha256:0", Vec::new(), BTreeMap::new());
        assert_eq!(spec.entrypoint, Some(vec![binary.to_string()]));
        assert_eq!(spec.command, ["query-job", SPEC_PATH]);
    }

    // A workspace bucket of another group, a table bucket among them, answers exactly as a
    // missing one; the caller's own table bucket is refused as a table bucket.
    #[tokio::test]
    async fn hides_foreign_buckets() {
        use crate::tests::distributed::{bucket_info, node_state, write};
        use aruna_core::keyspaces::{S3_BUCKET_KEYSPACE, TABLE_BUCKET_KEYSPACE};
        use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};
        use axum::response::IntoResponse;

        let node = node_state().await;
        let other = Ulid::from_bytes([40; 16]);
        for (bucket, group) in [("plain", other), ("lake", other), ("tables", node.group_id)] {
            let info = bucket_info(group, None).to_bytes().unwrap();
            write(&node.state, S3_BUCKET_KEYSPACE, bucket.into(), info).await;
        }
        let row = TableBucket {
            incarnation: 1,
            created_at_ms: 1,
            created_by: node.owner.user_id,
        };
        for bucket in ["lake", "tables"] {
            let value = row.to_bytes().unwrap();
            write(
                &node.state,
                TABLE_BUCKET_KEYSPACE,
                bucket_key(bucket),
                value,
            )
            .await;
        }
        let mut answers = Vec::new();
        for bucket in ["absent", "plain", "lake"] {
            let refused = output_bucket(&node.state, &node.owner, node.group_id, bucket).await;
            let response = refused.expect_err("refused").into_response();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
            answers.push((status, body.unwrap()));
        }
        assert_eq!(answers[0].0, StatusCode::NOT_FOUND);
        assert_eq!(answers[1], answers[0]);
        assert_eq!(answers[2], answers[0]);
        let own = output_bucket(&node.state, &node.owner, node.group_id, "tables").await;
        let refused = own.expect_err("a table bucket");
        assert!(
            matches!(
                refused,
                ServerError::Refused(StatusCode::CONFLICT, "table_bucket", _)
            ),
            "{refused:?}"
        );
    }

    /// The status and body a SQL job that reads and writes `bucket` gets as `auth`.
    async fn sql_answer(
        node: &crate::tests::distributed::Node,
        auth: &AuthContext,
        bucket: &str,
    ) -> (StatusCode, Bytes) {
        use axum::response::IntoResponse;

        let request = SqlJobRequest {
            bucket: bucket.to_string(),
            sql: "SELECT 1".to_string(),
            tables: BTreeMap::new(),
            output_bucket: bucket.to_string(),
            output_prefix: None,
            resources: JobResources::default(),
        };
        let bearer = Extension(Some(ValidatedBearer::new_for_test("caller-token")));
        let (state, auth) = (State(node.state.clone()), RealmAuth(auth.clone()));
        let refused = submit_sql_job(state, auth, bearer, JsonBody(request)).await;
        let response = refused.expect_err("refused").into_response();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        (status, body.unwrap())
    }

    // The SQL job route answers a bucket of a group the caller cannot read exactly as a missing
    // one, refuses a caller who reads the group but may not write it, and lets a writer whom a
    // request policy refuses READ on the group go on as before.
    #[tokio::test]
    async fn sql_hides_groups() {
        use crate::tests::distributed::{BUCKET, LOCAL, PEER, node_state, write};
        use crate::tests::routes::open_paths;
        use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
        use aruna_core::request_policy::{PolicyKind, RequestPolicy};
        use aruna_core::structs::identity::auth::Actor;
        use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNode, RealmNodeKind};

        let node = node_state().await;
        let missing = sql_answer(&node, &node.stranger, "absent").await;
        assert_eq!(missing.0, StatusCode::NOT_FOUND);
        assert_eq!(sql_answer(&node, &node.stranger, BUCKET).await, missing);
        let (realm_id, node_id) = (node.state.get_realm_id(), node.state.get_node_id());
        let actor = Actor {
            node_id,
            user_id: node.owner.user_id,
            realm_id,
        };
        let group = group_permission_path(realm_id, node.group_id, node_id);
        let open = [group.clone()];
        open_paths(&node.state.get_ctx(), &actor, node.group_id, &open).await;
        let denied = sql_answer(&node, &node.stranger, BUCKET).await;
        assert_eq!(denied.0, StatusCode::FORBIDDEN);

        let before = sql_answer(&node, &node.owner, BUCKET).await;
        let refused = matches!(before.0, StatusCode::NOT_FOUND | StatusCode::FORBIDDEN);
        assert!(!refused, "the owner passes the group check: {before:?}");
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.nodes = [LOCAL, PEER]
            .map(|seed| RealmNode {
                node_id: crate::tests::distributed::node_id(seed).to_string(),
                kind: RealmNodeKind::Server,
            })
            .to_vec();
        config.request_policies.push(RequestPolicy {
            policy_id: Ulid::from_bytes([7; 16]),
            name: "no-group-reads".to_string(),
            kind: PolicyKind::Deny,
            when: None,
            expression: format!("permission == 'read' && path == '{group}'"),
            enabled: true,
        });
        let (key, value) = (
            realm_id.as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        );
        write(&node.state, REALM_CONFIG_KEYSPACE, key, value).await;
        assert_eq!(sql_answer(&node, &node.owner, BUCKET).await, before);
    }
}
