//! Builds applet sources in the curated builder and manages the drafts the builds produce.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::applet::manifest::LOCKFILE;
use aruna_core::applet::record::{Applet, Draft, PinnedObject};
use aruna_core::applet::settings::BuildingSettings;
use aruna_core::job_request::SubmissionScope;
use aruna_core::structs::execution::job::family::LogicalJobState;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_work::applets::build::{StageOperation, build_spec};
use aruna_ops_work::applets::change::{AppletChange, ChangeAppletOperation};
use aruna_ops_work::applets::draft::{DraftAction, DraftOperation};
use aruna_ops_work::applets::{AppletAccessOperation, Need};
use aruna_ops_work::jobs::lifecycle::submit_external::ExternalSubmission;
use aruna_ops_work::jobs::output_access::OutputWriter;
use aruna_runner::driver::drive;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::edge::{MAX_MANIFEST, read_bytes};
use super::source::{ReleaseRequest, ReleasedVersion};
use super::{applet_error, applet_id, require_feature};
use crate::auth::{UnrestrictedAuth, ValidatedBearer};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::jobs::{JobRequestError, family_report, map_job_route, rfc3339, submit_with_writer};
use crate::routes::git::git_node;
use crate::server::state::ServerState;

/// Bytes a build's lockfile may hold.
const MAX_LOCKFILE: usize = 16 << 20;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(start_build))
        .routes(routes!(list_drafts, capture_draft))
        .routes(routes!(delete_draft))
        .routes(routes!(keep_draft))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DraftState {
    Building,
    Ready,
    Failed,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletDraft, example = json!({
    "build_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "job_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z3",
    "state": "ready", "commit": "9fceb02d0ae598e95dc970b74767f19372d61af8",
    "started_by": "01K8W1A0000000000000000000", "started_at": "2026-11-24T08:00:00+00:00",
    "expires_at": "2026-11-25T08:00:00+00:00", "reason": null
}))]
pub struct DraftBody {
    pub build_id: String,
    /// The builder job; its logs and state are read through the job routes.
    pub job_id: String,
    pub state: DraftState,
    pub commit: String,
    pub started_by: String,
    pub started_at: String,
    /// When the draft and its files go away unless kept.
    pub expires_at: String,
    /// Why the build failed.
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = AppletDrafts, example = json!({
    "max": 6, "remaining": 5, "ttl_hours": 24, "drafts": []
}))]
pub struct DraftsBody {
    /// Drafts the applet may keep at once, running builds included.
    pub max: usize,
    /// How many more builds may start now.
    pub remaining: usize,
    pub ttl_hours: u64,
    pub drafts: Vec<DraftBody>,
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
#[schema(example = json!({"build_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2"}))]
pub struct CaptureRequest {
    pub build_id: String,
}

#[utoipa::path(
    post,
    path = "/applets/{applet_id}/builds",
    tag = "applets",
    summary = "Build a commit folder into a draft",
    description = r#"Starts the curated builder on one revision folder of the applet repository.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's held
applet bucket on the applet's host node and READ on its repository document.

**Behavior**
- The folder's files are pinned in the held bucket and mounted read-only at `/src` of a batch
  job running the node's pinned builder image on its builder backend.
- The job gets no credential and no network. It writes the site, `package-lock.json` and, with
  `ARUNA_PREVIEW_SOURCE_MAP=1`, `aruna-source-map.json` into `/out`.
- The build counts as a draft at once; `GET /applets/{applet_id}/drafts` shows the room left.
  Capture the finished build with `POST /applets/{applet_id}/drafts`.

**Limits**
- At most the node's `max` drafts at once; each lives `ttl_hours` unless kept."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    request_body = ReleaseRequest,
    responses(
        (status = 202, description = "The build started", body = DraftBody),
        (status = 400, description = "Malformed body, an empty folder or too many bytes", body = ErrorResponse),
        (status = 403, description = "No WRITE on the held bucket", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 409, description = "No room for a draft, no repository, taken down, hosted elsewhere, applets are off, or the group's storage is full", body = ErrorResponse),
        (status = 503, description = "This node builds no applets", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn start_build(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<ReleaseRequest>,
) -> ServerResult<(StatusCode, Json<DraftBody>)> {
    let settings = building(&state)?.clone();
    let applet = writable(&state, &auth, &id).await?.applet_id;
    let build_id = Ulid::generate();
    let source = (
        body.revision.unwrap_or_else(|| "main".to_string()),
        body.root.unwrap_or_default(),
    );
    let node = git_node(&state);
    let stage = StageOperation::new(
        (&node, &auth),
        (applet, build_id),
        settings.max_drafts,
        source,
    )
    .with_disabled_features(state.disabled_features());
    let staged = drive(stage, &state.get_ctx()).await.map_err(applet_error)?;
    let spec = build_spec(&staged, build_id, &settings);
    let token = crate::metadata::forwarded_auth_token(bearer)?;
    let submission = ExternalSubmission {
        spec,
        created_by: auth.user_id,
        scope: SubmissionScope::Keyed(format!("applet-build-{build_id}")),
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        retention_ms: state.rocrate_limits().artifact_retention_ms,
        auth_token: token,
    };
    // The output check sees the caller's session, as the access check above did.
    let writer = OutputWriter::submitter(auth.clone());
    let accepted = submit_with_writer(&state, submission, Some(writer))
        .await
        .map_err(|error| ServerError::from(JobRequestError::from_submit(error)))?;
    let draft = Draft {
        build_id,
        job_id: accepted.job_id.as_ulid(),
        commit: staged.commit,
        started_by: auth.user_id,
        started_at_ms: 0,
        expires_at_ms: 0,
        manifest: None,
        failed: None,
    };
    let change = AppletChange::StartBuild {
        draft: Box::new(draft),
        max: settings.max_drafts,
        ttl_ms: settings.draft_ttl_hours.saturating_mul(3_600_000),
    };
    let write = ChangeAppletOperation::new(&auth, (applet, None), change, state.get_node_id())
        .with_disabled_features(state.disabled_features());
    let record = drive(write, &state.get_ctx()).await.map_err(applet_error)?;
    let draft = record.draft(build_id).ok_or(ServerError::NotFound)?;
    Ok((StatusCode::ACCEPTED, Json(draft_body(draft))))
}

#[utoipa::path(
    get,
    path = "/applets/{applet_id}/drafts",
    operation_id = "list_applet_drafts",
    tag = "applets",
    summary = "List an applet's drafts and the room left",
    description = r#"Lists the running and finished builds of an applet with their expiry and how many more may start.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's data
on the applet's host node."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    responses(
        (status = 200, description = "The drafts", body = DraftsBody),
        (status = 403, description = "No WRITE on the group's data", body = ErrorResponse),
        (status = 404, description = "No such applet", body = ErrorResponse),
        (status = 503, description = "This node builds no applets", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_drafts(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
) -> ServerResult<Json<DraftsBody>> {
    let settings = building(&state)?;
    let read = AppletAccessOperation::new(&auth, applet_id(&id)?, Need::Write);
    let applet = drive(read, &state.get_ctx()).await.map_err(applet_error)?;
    Ok(Json(drafts_body(&applet, settings)))
}

#[utoipa::path(
    post,
    path = "/applets/{applet_id}/drafts",
    tag = "applets",
    summary = "Capture a finished build as a draft",
    description = r#"Pins the outputs of a finished build as a draft that only previewers see.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's held
applet bucket on the applet's host node.

**Behavior**
- A successful build becomes `ready`: its files are pinned exactly as the builder wrote them,
  `aruna-source-map.json` is kept apart from the served files and `package-lock.json` gives the
  package list.
- A failed or cancelled build, and one whose outputs make no site (no root `index.html`, an
  output without a digest, or a changed lockfile), becomes `failed` with its reason. It still
  counts until it is deleted or expires.
- A build that still runs answers 409."#,
    params(("applet_id" = String, Path, description = "Applet id; an unparseable id is 404")),
    request_body = CaptureRequest,
    responses(
        (status = 200, description = "The captured draft", body = DraftBody),
        (status = 400, description = "Malformed body", body = ErrorResponse),
        (status = 403, description = "No WRITE on the held bucket", body = ErrorResponse),
        (status = 404, description = "No such applet or draft", body = ErrorResponse),
        (status = 409, description = "The build still runs or was captured already, or the group's storage is full", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn capture_draft(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<CaptureRequest>,
) -> ServerResult<Json<DraftBody>> {
    let applet = writable(&state, &auth, &id).await?;
    let build = build_id(&body.build_id)?;
    let draft = applet.draft(build).ok_or(ServerError::NotFound)?;
    let job = JobId::try_from_bytes(draft.job_id.to_bytes()).map_err(|_| ServerError::NotFound)?;
    let starter = AuthContext::new(draft.started_by, auth.realm_id);
    let report = family_report(&state.get_ctx(), &starter, job)
        .await
        .ok_or(ServerError::NotFound)?
        .map_err(map_job_route)?;
    if report.spec.group_id != applet.group_id {
        return Err(ServerError::NotFound);
    }
    let action = match report.state {
        LogicalJobState::Succeeded => DraftAction::Capture {
            lockfile: lockfile(&state, &applet, &report.outputs).await?,
            outputs: report.outputs,
        },
        LogicalJobState::Failed | LogicalJobState::Cancelled | LogicalJobState::NotRun => {
            DraftAction::Fail(format!("the build ended {}", report.state.name()))
        }
        LogicalJobState::Indeterminate if report.locally_exhausted => {
            DraftAction::Fail("the build exhausted its attempts".to_string())
        }
        _ => return Err(ServerError::Conflict("the build still runs".to_string())),
    };
    let node = git_node(&state);
    let capture = DraftOperation::new((&node, &auth), (applet.applet_id, build), action)
        .with_disabled_features(state.disabled_features());
    let record = drive(capture, &state.get_ctx())
        .await
        .map_err(applet_error)?;
    let draft = record.draft(build).ok_or(ServerError::NotFound)?;
    Ok(Json(draft_body(draft)))
}

#[utoipa::path(
    delete,
    path = "/applets/{applet_id}/drafts/{build_id}",
    operation_id = "delete_applet_draft",
    tag = "applets",
    summary = "Delete a draft",
    description = r#"Drops a draft, running or finished, and frees its room.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's data
on the applet's host node.

**Behavior**
- A running build is not cancelled here; cancel its job through the job routes."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("build_id" = String, Path, description = "Build id; an unparseable id is 404")
    ),
    responses(
        (status = 204, description = "The draft is gone"),
        (status = 403, description = "No WRITE on the group's data", body = ErrorResponse),
        (status = 404, description = "No such applet or draft", body = ErrorResponse),
        (status = 409, description = "The applet is hosted elsewhere", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_draft(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((id, build)): Path<(String, String)>,
) -> ServerResult<StatusCode> {
    let applet = applet_id(&id)?;
    let change = AppletChange::DropDraft {
        build_id: build_id(&build)?,
    };
    let write = ChangeAppletOperation::new(&auth, (applet, None), change, state.get_node_id())
        .with_disabled_features(state.disabled_features());
    drive(write, &state.get_ctx()).await.map_err(applet_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/applets/{applet_id}/drafts/{build_id}/keep",
    tag = "applets",
    summary = "Keep a draft as a private version",
    description = r#"Turns a ready draft into the next private version without building again.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's held
applet bucket on the applet's host node.

**Behavior**
- The version pins the very objects the draft pinned, source map included, so approvers review
  exactly what the previewers saw.
- The draft is gone afterwards and its room is free."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("build_id" = String, Path, description = "Build id; an unparseable id is 404")
    ),
    responses(
        (status = 201, description = "The new private version", body = ReleasedVersion),
        (status = 403, description = "No WRITE on the held bucket", body = ErrorResponse),
        (status = 404, description = "No such applet or draft", body = ErrorResponse),
        (status = 409, description = "The draft is not ready, the applet is taken down, the version number moved, or the group's storage is full", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn keep_draft(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((id, build)): Path<(String, String)>,
) -> ServerResult<(StatusCode, Json<ReleasedVersion>)> {
    let applet = writable(&state, &auth, &id).await?;
    let build = build_id(&build)?;
    let draft = applet.draft(build).ok_or(ServerError::NotFound)?;
    let pinned = (draft.manifest.clone())
        .ok_or_else(|| ServerError::Conflict("the draft is not ready".to_string()))?;
    let bytes = read_bytes(&state, &applet, &pinned, MAX_MANIFEST).await?;
    let node = git_node(&state);
    let action = DraftAction::Keep(Bytes::from(bytes));
    let keep = DraftOperation::new((&node, &auth), (applet.applet_id, build), action)
        .with_disabled_features(state.disabled_features());
    let record = drive(keep, &state.get_ctx()).await.map_err(applet_error)?;
    let entry = (record.versions.iter())
        .max_by_key(|entry| entry.version)
        .ok_or(ServerError::NotFound)?;
    Ok((
        StatusCode::CREATED,
        Json(ReleasedVersion {
            version: entry.version,
            commit: entry.commit.clone(),
            state: super::wire::VersionStateBody::Private,
        }),
    ))
}

fn building(state: &ServerState) -> ServerResult<&BuildingSettings> {
    (state.applet_settings().building.as_ref()).ok_or_else(|| {
        ServerError::ServiceUnavailableReason("this node builds no applets".to_string())
    })
}

/// The applet as a caller that may change it reads it, after the feature check.
async fn writable(state: &ServerState, auth: &AuthContext, id: &str) -> ServerResult<Applet> {
    let read = AppletAccessOperation::new(auth, applet_id(id)?, Need::Write);
    let applet = drive(read, &state.get_ctx()).await.map_err(applet_error)?;
    require_feature(state, applet.group_id).await?;
    Ok(applet)
}

fn drafts_body(applet: &Applet, settings: &BuildingSettings) -> DraftsBody {
    DraftsBody {
        max: settings.max_drafts,
        remaining: applet.draft_room(settings.max_drafts),
        ttl_hours: settings.draft_ttl_hours,
        drafts: applet.drafts.iter().map(draft_body).collect(),
    }
}

fn draft_body(draft: &Draft) -> DraftBody {
    DraftBody {
        build_id: draft.build_id.to_string(),
        job_id: draft.job_id.to_string(),
        state: match (&draft.manifest, &draft.failed) {
            (Some(_), _) => DraftState::Ready,
            (None, Some(_)) => DraftState::Failed,
            (None, None) => DraftState::Building,
        },
        commit: draft.commit.clone(),
        started_by: draft.started_by.to_string(),
        started_at: rfc3339(draft.started_at_ms),
        expires_at: rfc3339(draft.expires_at_ms),
        reason: draft.failed.clone(),
    }
}

fn build_id(text: &str) -> ServerResult<Ulid> {
    Ulid::from_string(text).map_err(|_| ServerError::NotFound)
}

/// The lockfile output of a successful build, read so its packages can be listed.
async fn lockfile(
    state: &ServerState,
    applet: &Applet,
    outputs: &[aruna_core::structs::execution::job::local::OutputObject],
) -> ServerResult<Option<Bytes>> {
    let suffix = format!("/out/{LOCKFILE}");
    let Some(output) = outputs.iter().find(|output| output.key.ends_with(&suffix)) else {
        return Ok(None);
    };
    let pinned = PinnedObject {
        node: output.node_id,
        bucket: output.bucket.clone(),
        key: output.key.clone(),
        version_id: output.version_id.to_string(),
        blake3: output.digest.clone().unwrap_or_default(),
    };
    let bytes = read_bytes(state, applet, &pinned, MAX_LOCKFILE).await?;
    Ok(Some(Bytes::from(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::applets::tests::sample_hosting;
    use crate::tests::distributed::{LOCAL, node_state, write};
    use aruna_core::applet::record::{Access, Embedding, Grants, Lifecycle, applet_key};
    use aruna_core::applet::settings::AppletSettings;
    use aruna_core::keyspaces::{
        APPLETS_KEYSPACE, AUTH_KEYSPACE, FAMILY_ALIAS_KEYSPACE, FAMILY_PROJECTION_KEYSPACE,
        FAMILY_RECORD_KEYSPACE, REALM_CONFIG_KEYSPACE,
    };
    use aruna_core::structs::execution::job::family::{
        EffectiveResources, ExecutionRole, JobAdmissionRecord, JobFamilyId, JobFamilyRecord,
        JobProjection, JobRecordEnvelope, JobRetryPolicy, LogicalJobSpec, OutputSet,
        PhysicalExecutionState, ProjectedExecution, SubmissionId,
    };
    use aruna_core::structs::execution::job::input::{
        CollisionPolicy, ComputeResources, ExecutionSpec,
    };
    use aruna_core::structs::execution::job::record_keys::{alias_key, family_prefix, record_key};
    use aruna_core::structs::execution::job::record_rows::{
        PROJECTION_CACHE_VERSION, ProjectionCache, to_bytes,
    };
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;

    /// What the owner of a build, or a teammate with the group's `role`, gets for a builder job
    /// that ended in `ended`.
    async fn captured(
        ended: LogicalJobState,
        executions: Vec<ProjectedExecution>,
        role: Option<&str>,
    ) -> ServerResult<Json<DraftBody>> {
        let node = node_state().await;
        let settings = AppletSettings {
            hosting: Some(sample_hosting()),
            building: None,
        };
        let state = Arc::new((*node.state).clone().with_applets(settings));
        let realm_id = state.get_realm_id();
        let node_id = state.get_node_id();
        let owner = node.owner.user_id;
        let caller = match role {
            Some(_) => node.stranger.clone(),
            None => node.owner.clone(),
        };
        let actor = Actor {
            node_id,
            user_id: owner,
            realm_id,
        };

        let mut config = super::super::realm_config(&state).await.unwrap();
        config.features.insert(
            Feature::Applets,
            FeatureMode::Scoped {
                default: true,
                groups: Default::default(),
            },
        );
        config.seed_default_placement();
        config.snapshot_candidate_map();
        write(
            &state,
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;
        let mut group_auth =
            GroupAuthorizationDocument::default_group_doc(owner, realm_id, node.group_id);
        for given in group_auth.roles.values_mut() {
            if Some(given.name.as_str()) == role {
                given.assigned_users.insert(node.stranger.user_id);
            }
        }
        write(
            &state,
            AUTH_KEYSPACE,
            node.group_id.to_bytes().to_vec(),
            group_auth.to_bytes(&actor).unwrap(),
        )
        .await;

        let build_id = Ulid::generate();
        let job = JobId::from_bytes([9u8; 16]);
        let submission_id = SubmissionId::keyed(owner, b"applet-build");
        let request_digest = [1u8; 32];
        let family = JobFamilyId {
            submission_id,
            request_digest,
        };
        let resources = EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1024,
            disk_bytes: 2048,
            max_walltime_ms: 60_000,
            preemptible: false,
            gpus: 0,
        };
        let payload = ExecutionSpec {
            group_id: node.group_id,
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".into(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: CollisionPolicy::default(),
            target_node_id: None,
            table_job: None,
        };
        let spec = LogicalJobSpec {
            submission_id,
            job_id: job,
            origin_node_id: node_id,
            ingress_node_id: node_id,
            realm_id,
            group_id: node.group_id,
            created_by: owner,
            created_at_ms: 1_000,
            retention_ms: aruna_core::structs::execution::job::identity::RETENTION_MS,
            payload,
            request_digest,
            spec_digest: [0u8; 32],
            resources,
            retry: JobRetryPolicy {
                launches_per_witness: 2,
            },
            admission: JobAdmissionRecord {
                submission_id,
                request_digest,
                job_id: job,
                group_id: node.group_id,
                admitting_node_id: node_id,
                membership_generation: 1,
                resources,
                admitted_at_ms: 1_000,
            },
            captured_inputs: Vec::new(),
            input_pages: None,
            output_policies: Vec::new(),
            placement: config.family_placement(submission_id).unwrap(),
            session: None,
        }
        .store_digest()
        .unwrap();
        let secret = iroh::SecretKey::from_bytes(&LOCAL);
        let envelope =
            JobRecordEnvelope::sign(realm_id, JobFamilyRecord::Spec(Box::new(spec)), &secret)
                .unwrap();
        let projection = JobProjection {
            submission_id,
            request_digest,
            canonical_job_id: job,
            aliases: vec![job],
            state: ended,
            canonical_execution_id: None,
            executions,
            outputs: OutputSet::new(Vec::new()).unwrap(),
            cancel_requested: false,
            expiry_reason: None,
        };
        let cache = ProjectionCache {
            version: PROJECTION_CACHE_VERSION,
            revision: 1,
            stale: false,
            projection: Some(projection),
        };
        write(
            &state,
            FAMILY_ALIAS_KEYSPACE,
            alias_key(job, &family).to_vec(),
            Vec::new(),
        )
        .await;
        write(
            &state,
            FAMILY_PROJECTION_KEYSPACE,
            family_prefix(&family).to_vec(),
            to_bytes(&cache).unwrap(),
        )
        .await;
        write(
            &state,
            FAMILY_RECORD_KEYSPACE,
            record_key(&envelope.key()).to_vec(),
            to_bytes(&envelope).unwrap(),
        )
        .await;

        let applet = Applet {
            applet_id: Ulid::generate(),
            group_id: node.group_id,
            name: "Bakta".into(),
            slug: "bakta".into(),
            host: "bakta.apps.example.net".into(),
            repository: None,
            host_node: node_id,
            lifecycle: Lifecycle::Private,
            access: Access::Private,
            live: None,
            versions: Vec::new(),
            drafts: vec![Draft {
                build_id,
                job_id: job.as_ulid(),
                commit: "deadbeef".into(),
                started_by: owner,
                started_at_ms: 0,
                expires_at_ms: u64::MAX,
                manifest: None,
                failed: None,
            }],
            grants: Grants::default(),
            embedding: Embedding::default(),
            guests: None,
            domains: Vec::new(),
            pending: None,
            account: None,
            role_id: None,
            visitor_salt: [0; 32],
            created_by: owner,
            created_at_ms: 0,
            revision: 1,
            automations: Vec::new(),
        };
        write(
            &state,
            APPLETS_KEYSPACE,
            applet_key(applet.applet_id).to_vec(),
            applet.to_bytes().unwrap(),
        )
        .await;

        let request = CaptureRequest {
            build_id: build_id.to_string(),
        };
        let applet_id = Path(applet.applet_id.to_string());
        capture_draft(
            State(state),
            UnrestrictedAuth(caller),
            applet_id,
            JsonBody(request),
        )
        .await
    }

    #[tokio::test]
    async fn teammate_captures_draft() {
        let taken = captured(LogicalJobState::Failed, Vec::new(), Some("user")).await;
        assert!(
            matches!(&taken, Ok(Json(body)) if body.state == DraftState::Failed),
            "{taken:?}"
        );
        // Who may only read the applet takes over nothing.
        let refused = captured(LogicalJobState::Failed, Vec::new(), Some("viewer")).await;
        assert!(
            matches!(refused, Err(ServerError::Forbidden)),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn exhausted_build_fails() {
        let execution = ProjectedExecution {
            execution_id: Ulid::from_bytes([1u8; 16]),
            executor_node_id: iroh::SecretKey::from_bytes(&LOCAL).public(),
            state: PhysicalExecutionState::Failed,
            role: ExecutionRole::Redundant,
            started_at_ms: Some(1_000),
            observed_at_ms: Some(1_005),
            result: None,
        };
        let captured = captured(LogicalJobState::Indeterminate, vec![execution], None).await;
        assert!(
            matches!(&captured, Ok(Json(body)) if body.state == DraftState::Failed),
            "{captured:?}"
        );
    }
}
