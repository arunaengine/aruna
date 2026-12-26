//! Serves realm compute configuration, demand snapshots and operator drain controls.
//! Reported demand is approximate, and drain only stops new local work.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::compute::quota::{ComputeQuota, ResourceTotals};
use aruna_core::node::state::DrainStateOperation;
use aruna_core::node::state::ReadInfoOperation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::placement::compute_config::{
    GroupComputeQuota, LocationLink, RealmComputeConfig,
};
use aruna_core::structs::placement::policy::document::policy_admin_path;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::realm::set_compute::{SetComputeConfig, SetComputeOperation};
use aruna_ops_identity::realm::set_portal::policy_revision;
use aruna_ops_work::node::info::flows::{GroupDemandOperation, OperatorDrainOperation};
use aruna_runner::driver::drive;
use aruna_runner::driver::node_facts;
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::RealmAuth;
use crate::auth::ensure_permission;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::actor;
use crate::routes::info::TelemetryState;
use crate::server::state::ServerState;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(get_compute_config, put_compute_config))
        .routes(routes!(get_compute_snapshots))
        .routes(routes!(set_compute_drain))
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct LocationLinkBody {
    pub from: String,
    pub to: String,
    #[serde(rename = "bandwidth_bytes_per_sec")]
    pub bandwidth_per_sec: u64,
}

/// Every dimension is optional and an unconfigured one is unbounded, never zero.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ComputeQuotaBody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_jobs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cpu_cores: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ram_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_disk_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "max_job_cpu_cores")]
    pub job_cpu_cores: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "max_job_ram_bytes")]
    pub job_ram_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "max_job_disk_bytes")]
    pub job_disk_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "max_job_walltime_ms")]
    pub job_walltime_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct GroupQuotaBody {
    pub group_id: String,
    pub quota: ComputeQuotaBody,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ComputeConfigBody {
    pub links: Vec<LocationLinkBody>,
    #[serde(rename = "pessimistic_bandwidth_bytes_per_sec")]
    pub pessimistic_per_sec: u64,
    #[serde(rename = "availability_stale_after_ms")]
    pub availability_stale_ms: u64,
    #[serde(rename = "witness_base_delay_ms")]
    pub witness_delay_ms: u64,
    pub default_group_quota: ComputeQuotaBody,
    pub group_quotas: Vec<GroupQuotaBody>,
    #[serde(rename = "catch_up_after_ms")]
    pub catch_up_ms: u64,
    /// How long an interactive session job may stay without a queued or running
    /// cell before the executing node ends it.
    #[serde(rename = "session_idle_after_ms")]
    pub session_idle_ms: u64,
}

/// The stored compute configuration and its revision.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ComputeConfigView {
    #[serde(flatten)]
    pub config: ComputeConfigBody,
    /// Digest of the stored configuration.
    pub revision: String,
}

/// The configuration to store and the optional precondition for replacing it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ComputeConfigUpdate {
    #[serde(flatten)]
    pub config: ComputeConfigBody,
    /// The revision returned when the caller read the configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ResourceTotalsBody {
    pub count: u32,
    pub cpu_cores: u64,
    pub ram_bytes: u64,
    pub disk_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct NodeSnapshotBody {
    pub node_id: String,
    pub membership_generation: u64,
    pub publisher_generation: u64,
    pub observed_at_ms: u64,
    pub compute_draining: bool,
    pub leaving: bool,
    /// Exact local capacity this publisher holds for accepted executions.
    pub reserved: ResourceTotalsBody,
    /// Logical admitted demand groups this publisher observes.
    pub demand_groups: usize,
    /// The publisher holds more nonterminal families than it names one by one, or
    /// more groups than it names at all.
    pub demand_truncated: bool,
    /// Whether the reservation and demand come from a fresh or stale heartbeat, or from the last
    /// published document because no heartbeat is held.
    pub telemetry: TelemetryState,
    /// Age of the held heartbeat on this node's clock; absent without one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telemetry_age_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct GroupDemandBody {
    pub group_id: String,
    pub demand: ResourceTotalsBody,
    pub truncated: bool,
    pub quota: ComputeQuotaBody,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct DepartureBody {
    pub departed_at_ms: u64,
    pub membership_generation: u64,
    /// Executions still reserved here when this node departed. They are
    /// unresolved, never terminal: a departing node may not declare a remotely
    /// observed execution finished.
    pub unresolved: Vec<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ComputeSnapshotsResponse {
    pub operator_draining: bool,
    pub nodes: Vec<NodeSnapshotBody>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<GroupDemandBody>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub departure: Option<DepartureBody>,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct SnapshotQuery {
    pub group_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct DrainRequest {
    pub draining: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct DrainResponse {
    pub draining: bool,
    /// False when the node already had this drain state, so nothing was
    /// republished.
    pub changed: bool,
}

#[utoipa::path(
    get,
    path = "/compute/config",
    tag = "compute/admin",
    summary = "Read the realm compute configuration",
    description = r#"Returns the realm compute configuration this node currently holds.

**Authentication**: realm bearer token with READ on the realm configuration path.

**Behavior**
- Carries the operator knowledge no node can measure for itself: the directed bandwidth between
  placement locations the planner estimates transfers with, the bandwidth assumed for an
  unconfigured link, how long an availability sample counts for ranking, the per-rank delay of the
  leaderless witness schedule, how long a launch may stay without a receipt or an executor node may
  stay silent before the round plans again, how long an interactive session job may stay without a
  queued or running cell, and the standing compute quotas new admissions are decided against.
- A node-local read of the replicated realm configuration, so a change written on another node can
  be missing here until it arrives.
- An unset quota dimension is unbounded, never zero, and a group entry replaces the realm default
  wholesale rather than merging with it."#,
    responses(
        (status = 200, description = "The compute configuration this node holds", body = ComputeConfigView, example = json!({
            "revision": "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
            "links": [
                {
                    "from": "eu-west",
                    "to": "us-east",
                    "bandwidth_bytes_per_sec": 125000000_i64
                }
            ],
            "pessimistic_bandwidth_bytes_per_sec": 12500000_i64,
            "availability_stale_after_ms": 300000,
            "witness_base_delay_ms": 30000,
            "default_group_quota": {
                "max_jobs": 32,
                "max_cpu_cores": 128
            },
            "group_quotas": [
                {
                    "group_id": "01JABCDEF0123456789ABCDEFG",
                    "quota": {
                        "max_jobs": 8,
                        "max_job_walltime_ms": 3600000
                    }
                }
            ],
            "catch_up_after_ms": 300000,
            "session_idle_after_ms": 1800000
        })),
        (status = 403, description = "No READ on the realm configuration path, or a token of another realm", body = ErrorResponse),
        (status = 404, description = "This node holds no configuration document for its realm", body = ErrorResponse),
        (status = 500, description = "The stored configuration could not be read or decoded here, so absence was never established", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_compute_config(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
) -> ServerResult<Json<ComputeConfigView>> {
    let auth = require_config_admin(&state, auth, Permission::READ).await?;
    let config = drive(GetConfigOperation::new(auth.realm_id), &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    Ok(Json(config_view(&config.compute)?))
}

#[utoipa::path(
    put,
    path = "/compute/config",
    tag = "compute/admin",
    summary = "Replace the realm compute configuration",
    description = r#"Replaces the stored realm compute configuration with the submitted one.

**Authentication**: realm bearer token with WRITE on the realm configuration path. A management
node serves the call and every other node relays it to one.

**Behavior**
- The body replaces the stored configuration wholesale rather than patching it: links and group
  quotas absent from it are dropped, so send the complete intended configuration.
- Send the last read `revision` as `expected_revision` to reject stale changes with `409`.
  Omitting it permits an unconditional replacement.
- Link direction matters, because asymmetric uplinks between sites are the normal case.
- Quotas bound new logical admissions only. Lowering one never cancels, pauses or reclaims work
  that is already admitted, queued, preparing or running.
- The demand view is replicated, so concurrent partitions may overshoot a cap before converging;
  the only consequence is that further admissions are refused.
- The change is published through the shared realm configuration, so a concurrent update converges
  instead of one writer silently winning, and it takes effect on other nodes as it propagates.

**Limits** (all refused with 400)
- A duplicate directed link pair and a zero bandwidth are refused instead of clamped, since a zero
  would make one transfer estimate infinite.
- `witness_base_delay_ms` must be greater than zero: it is the per-rank fallback delay of the
  leaderless schedule, and zero would let every witness plan at once.
- `catch_up_after_ms` must be greater than zero: it is how long a launch may stay without a
  receipt and how long an executor node may stay silent before the round plans again, and zero
  would make every launch look overdue at once.
- `session_idle_after_ms` must be greater than zero: it is how long an interactive session job may
  stay without a queued or running cell before the executing node ends it."#,
    request_body(
        content = ComputeConfigUpdate,
        description = "The complete compute configuration to store",
        example = json!({
            "expected_revision": "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
            "links": [
                {
                    "from": "eu-west",
                    "to": "us-east",
                    "bandwidth_bytes_per_sec": 125000000_i64
                },
                {
                    "from": "us-east",
                    "to": "eu-west",
                    "bandwidth_bytes_per_sec": 62500000_i64
                }
            ],
            "pessimistic_bandwidth_bytes_per_sec": 12500000_i64,
            "availability_stale_after_ms": 300000,
            "witness_base_delay_ms": 30000,
            "default_group_quota": {
                "max_jobs": 32,
                "max_cpu_cores": 128
            },
            "group_quotas": [
                {
                    "group_id": "01JABCDEF0123456789ABCDEFG",
                    "quota": {
                        "max_jobs": 8,
                        "max_job_walltime_ms": 3600000
                    }
                }
            ],
            "catch_up_after_ms": 300000,
            "session_idle_after_ms": 1800000
        })
    ),
    responses(
        (status = 200, description = "The compute configuration now stored in the realm configuration", body = ComputeConfigView, example = json!({
            "revision": "5d1c0a6f9e1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5",
            "links": [
                {
                    "from": "eu-west",
                    "to": "us-east",
                    "bandwidth_bytes_per_sec": 125000000_i64
                },
                {
                    "from": "us-east",
                    "to": "eu-west",
                    "bandwidth_bytes_per_sec": 62500000_i64
                },
            ],
            "pessimistic_bandwidth_bytes_per_sec": 12500000_i64,
            "availability_stale_after_ms": 300000,
            "witness_base_delay_ms": 30000,
            "default_group_quota": {
                "max_jobs": 32,
                "max_cpu_cores": 128
            },
            "group_quotas": [
                {
                    "group_id": "01JABCDEF0123456789ABCDEFG",
                    "quota": {
                        "max_jobs": 8,
                        "max_job_walltime_ms": 3600000
                    },
                },
            ],
            "catch_up_after_ms": 300000,
            "session_idle_after_ms": 1800000
        })),
        (status = 400, description = "Malformed body, a malformed group id, a duplicate directed link or group entry, an empty or oversized location, a zero bandwidth, a zero witness delay, a zero catch-up wait, or a zero session idle timeout", body = ErrorResponse),
        (status = 403, description = "No WRITE on the realm configuration path, or a token of another realm", body = ErrorResponse),
        (status = 404, description = "This node holds no configuration document for its realm", body = ErrorResponse),
        (status = 409, description = "The configuration changed after the caller read `expected_revision`, so read it again; or another update of the realm configuration won the race, and the same body may be sent again", body = ErrorResponse),
        crate::openapi::RelayErrors
    ),
    security(("bearer_auth" = []))
)]
pub async fn put_compute_config(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    JsonBody(request): JsonBody<ComputeConfigUpdate>,
) -> ServerResult<Json<ComputeConfigView>> {
    // Request policies live at this boundary; the operation only checks roles.
    let auth = require_config_admin(&state, auth, Permission::WRITE).await?;
    let compute = compute_config(request.config)?;
    let stored = drive(
        SetComputeOperation::new(SetComputeConfig {
            actor: actor(&state, &auth),
            auth_context: auth,
            compute,
            expected_revision: request.expected_revision,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok(Json(config_view(&stored.compute)?))
}

#[utoipa::path(
    get,
    path = "/compute/snapshots",
    tag = "compute/admin",
    summary = "Read the observed compute snapshots",
    description = r#"Reports the compute demand and reservation snapshots this node has replicated.

**Authentication**: realm bearer token with READ on the realm configuration path.

**Behavior**
- Two controls are reported side by side and never summed: logical admitted demand, which the
  standing group quota is decided against, and exact physical reservations, which is capacity a
  target holds for accepted executions.
- Every publisher stamps its snapshot with its membership and publisher generations and the time it
  observed them, so a stale or superseded advertisement is recognizable rather than averaged in.
- `reserved` and the demand fields come from the latest heartbeat the node pushed. `telemetry` is
  `fresh` or `stale` with `telemetry_age_ms`, or `absent` when no heartbeat is held yet, in which
  case the values are those of the last published advertisement.
- `group_id` adds that group's merged demand next to the standing quota it is judged against; a
  family several holders name still counts once.
- `departure` is present only when this node itself departed, and lists the executions it could not
  resolve. Unresolved is not finished: a departing node never declares a remotely observed
  execution terminal, and removal is never blocked because those executions exist.

**Limits**
- All totals are approximate: they merge what this node has replicated, so a partition may overshoot
  a cap before convergence.
- `demand_truncated` marks a publisher that does not name every nonterminal family. Those of a group
  it names are added as a sum, so a family counts once for each holder that leaves it unnamed. A
  group it does not name at all is `truncated` in its merged demand.
- `group_id` must be a ULID."#,
    params(
        ("group_id" = Option<String>, Query, description = "Merge one group's demand and report the standing quota it is judged against")
    ),
    responses(
        (status = 200, description = "The snapshots this node has replicated, all approximate", body = ComputeSnapshotsResponse, example = json!({
            "operator_draining": false,
            "nodes": [
                {
                    "node_id": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                    "membership_generation": 4,
                    "publisher_generation": 118,
                    "observed_at_ms": 1755500000000u64,
                    "compute_draining": false,
                    "leaving": false,
                    "reserved": {
                        "count": 2,
                        "cpu_cores": 6,
                        "ram_bytes": 12884901888_i64,
                        "disk_bytes": 0
                    },
                    "demand_groups": 1,
                    "demand_truncated": false,
                    "telemetry": "fresh",
                    "telemetry_age_ms": 12000
                }
            ],
            "group": {
                "group_id": "01JABCDEF0123456789ABCDEFG",
                "demand": {
                    "count": 3,
                    "cpu_cores": 10,
                    "ram_bytes": 21474836480_i64,
                    "disk_bytes": 0
                },
                "truncated": false,
                "quota": {
                    "max_jobs": 8,
                    "max_job_walltime_ms": 3600000
                }
            }
        })),
        (status = 400, description = "`group_id` is not a ULID", body = ErrorResponse),
        (status = 403, description = "No READ on the realm configuration path, or a token of another realm", body = ErrorResponse),
        (status = 404, description = "This node holds no configuration document for its realm", body = ErrorResponse),
        (status = 500, description = "The stored configuration could not be read or decoded here, so absence was never established", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_compute_snapshots(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<SnapshotQuery>,
) -> ServerResult<Json<ComputeSnapshotsResponse>> {
    let auth = require_config_admin(&state, auth, Permission::READ).await?;
    let group_id = query
        .group_id
        .as_deref()
        .map(Ulid::from_string)
        .transpose()
        .map_err(|_| ServerError::BadRequest)?;
    let context = state.get_ctx();
    let config = drive(GetConfigOperation::new(auth.realm_id), &context)
        .await
        .map_err(ServerError::from)?;
    let members = config
        .node_ids()
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let documents = drive(ReadInfoOperation::new(members), context.as_ref())
        .await
        .map_err(|error| ServerError::InternalError(error.to_string().into()))?;

    let heartbeats = context.held_heartbeats();
    let nodes = documents
        .values()
        .map(|document| {
            let held = heartbeats.get(&document.node_id);
            let (epoch, reservation, demand) = held.map_or(
                (document.epoch, &document.reservation, &document.demand),
                |held| {
                    (
                        held.heartbeat.epoch,
                        &held.heartbeat.reservation,
                        &held.heartbeat.demand,
                    )
                },
            );
            NodeSnapshotBody {
                node_id: document.node_id.to_string(),
                membership_generation: epoch.membership_generation,
                publisher_generation: epoch.publisher_generation,
                observed_at_ms: epoch.observed_at_ms,
                compute_draining: document.compute_draining,
                leaving: document.leaving,
                reserved: reservation.reserved.into(),
                demand_groups: demand.groups.len(),
                demand_truncated: demand.truncated
                    || demand.groups.iter().any(|group| group.rest.count > 0),
                telemetry: TelemetryState::of(held),
                telemetry_age_ms: held.map(|held| held.age_ms),
            }
        })
        .collect();

    let group = match group_id {
        Some(group_id) => {
            let fresh = context.fresh_heartbeats();
            let view =
                GroupDemandOperation::new(auth.realm_id, state.get_node_id(), group_id, fresh);
            let (demand, truncated) = drive(view, context.as_ref())
                .await
                .map_err(|error| ServerError::InternalError(error.to_string().into()))?;
            let quota = config
                .compute
                .effective_quota(&group_id)
                .map_err(|error| ServerError::InternalError(error.into()))?;
            Some(GroupDemandBody {
                group_id: group_id.to_string(),
                demand: demand.into(),
                truncated,
                quota: quota.into(),
            })
        }
        None => None,
    };
    let drain = drive(DrainStateOperation::new(), context.as_ref())
        .await
        .map_err(|error| ServerError::InternalError(error.to_string().into()))?;
    let departure = drain.departure.map(|report| DepartureBody {
        departed_at_ms: report.departed_at_ms,
        membership_generation: report.membership_generation,
        unresolved: report
            .unresolved
            .iter()
            .map(ulid::Ulid::to_string)
            .collect(),
        truncated: report.truncated,
    });
    Ok(Json(ComputeSnapshotsResponse {
        operator_draining: drain.operator_draining,
        nodes,
        group,
        departure,
    }))
}

#[utoipa::path(
    post,
    path = "/compute/drain",
    tag = "compute/admin",
    summary = "Drain or undrain this node's compute plane",
    description = r#"Sets whether this node advertises its compute plane as draining.

**Authentication**: realm bearer token with WRITE on the realm configuration path.

**Behavior**
- No planner selects a draining node for new executions and it declines launch offers, while
  everything that already holds a receipt keeps running: draining never cancels admitted, queued,
  preparing or running work, and never revokes a reservation.
- The operator drain is stored separately from the departure state a placement change causes, so
  returning to the placement map cannot silently undrain a node an operator drained; undrain it
  explicitly with `draining` false.
- A node that is leaving the realm stays draining regardless.
- `changed` reports that the durable flag moved, not that the advertisement was republished; the
  advertisement follows, and other nodes stop planning here as it propagates."#,
    request_body(
        content = DrainRequest,
        description = "Whether this node's compute plane should be drained",
        example = json!({
            "draining": true
        })
    ),
    responses(
        (status = 200, description = "The drain state now advertised by this node", body = DrainResponse, example = json!({
            "draining": true,
            "changed": true
        })),
        (status = 400, description = "Malformed body", body = ErrorResponse),
        (status = 403, description = "No WRITE on the realm configuration path, or a token of another realm", body = ErrorResponse),
        (status = 503, description = "The advertisement could not be republished; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn set_compute_drain(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    JsonBody(request): JsonBody<DrainRequest>,
) -> ServerResult<(StatusCode, Json<DrainResponse>)> {
    let auth = require_config_admin(&state, auth, Permission::WRITE).await?;
    let context = state.get_ctx();
    let drain = OperatorDrainOperation::new(
        auth.realm_id,
        state.get_node_id(),
        request.draining,
        node_facts(&context),
    );
    let changed = drive(drain, context.as_ref())
        .await
        .map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))?;
    Ok((
        StatusCode::OK,
        Json(DrainResponse {
            draining: request.draining,
            changed,
        }),
    ))
}

impl From<ComputeQuota> for ComputeQuotaBody {
    fn from(quota: ComputeQuota) -> Self {
        Self {
            max_jobs: quota.max_jobs,
            max_cpu_cores: quota.max_cpu_cores,
            max_ram_bytes: quota.max_ram_bytes,
            max_disk_bytes: quota.max_disk_bytes,
            job_cpu_cores: quota.job_cpu_cores,
            job_ram_bytes: quota.job_ram_bytes,
            job_disk_bytes: quota.job_disk_bytes,
            job_walltime_ms: quota.job_walltime_ms,
        }
    }
}

impl From<ComputeQuotaBody> for ComputeQuota {
    fn from(body: ComputeQuotaBody) -> Self {
        Self {
            max_jobs: body.max_jobs,
            max_cpu_cores: body.max_cpu_cores,
            max_ram_bytes: body.max_ram_bytes,
            max_disk_bytes: body.max_disk_bytes,
            job_cpu_cores: body.job_cpu_cores,
            job_ram_bytes: body.job_ram_bytes,
            job_disk_bytes: body.job_disk_bytes,
            job_walltime_ms: body.job_walltime_ms,
        }
    }
}

impl From<ResourceTotals> for ResourceTotalsBody {
    fn from(totals: ResourceTotals) -> Self {
        Self {
            count: totals.count,
            cpu_cores: totals.cpu_cores,
            ram_bytes: totals.ram_bytes,
            disk_bytes: totals.disk_bytes,
        }
    }
}

async fn require_config_admin(
    state: &Arc<ServerState>,
    auth: AuthContext,
    permission: Permission,
) -> ServerResult<AuthContext> {
    ensure_permission(state, &auth, policy_admin_path(auth.realm_id), permission).await?;
    Ok(auth)
}

fn config_view(compute: &RealmComputeConfig) -> ServerResult<ComputeConfigView> {
    let revision = policy_revision(compute);
    Ok(ComputeConfigView {
        config: config_body(compute),
        revision: revision.map_err(|error| ServerError::InternalError(error.into()))?,
    })
}

fn config_body(compute: &RealmComputeConfig) -> ComputeConfigBody {
    ComputeConfigBody {
        links: compute
            .links
            .iter()
            .map(|link| LocationLinkBody {
                from: link.from.clone(),
                to: link.to.clone(),
                bandwidth_per_sec: link.bandwidth_per_sec,
            })
            .collect(),
        pessimistic_per_sec: compute.pessimistic_per_sec,
        availability_stale_ms: compute.availability_stale_ms,
        witness_delay_ms: compute.witness_delay_ms,
        default_group_quota: compute.default_group_quota.into(),
        group_quotas: compute
            .group_quotas
            .iter()
            .map(|entry| GroupQuotaBody {
                group_id: entry.group_id.to_string(),
                quota: entry.quota.into(),
            })
            .collect(),
        catch_up_ms: compute.catch_up_ms,
        session_idle_ms: compute.session_idle_ms,
    }
}

fn compute_config(body: ComputeConfigBody) -> ServerResult<RealmComputeConfig> {
    let mut group_quotas = Vec::with_capacity(body.group_quotas.len());
    for entry in body.group_quotas {
        group_quotas.push(GroupComputeQuota {
            group_id: Ulid::from_string(&entry.group_id).map_err(|_| ServerError::BadRequest)?,
            quota: entry.quota.into(),
        });
    }
    Ok(RealmComputeConfig {
        links: body
            .links
            .into_iter()
            .map(|link| LocationLink {
                from: link.from,
                to: link.to,
                bandwidth_per_sec: link.bandwidth_per_sec,
            })
            .collect(),
        pessimistic_per_sec: body.pessimistic_per_sec,
        availability_stale_ms: body.availability_stale_ms,
        witness_delay_ms: body.witness_delay_ms,
        default_group_quota: body.default_group_quota.into(),
        group_quotas,
        catch_up_ms: body.catch_up_ms,
        session_idle_ms: body.session_idle_ms,
    })
}

#[cfg(test)]
#[path = "compute_tests.rs"]
mod pure_tests;

#[cfg(test)]
mod route_tests {
    use super::*;
    use crate::tests::realms::{admin_state, state_auth};
    use serde_json::{Value, json};

    #[tokio::test]
    async fn stale_config_conflicts() {
        // Two admins read the same settings, so the second save would undo the first unseen.
        let (_dir, state, admin) = admin_state().await;
        let caller = || RealmAuth(state_auth(&state, admin).expect("a signed-in caller"));
        let read = async || {
            let answer = get_compute_config(State(state.clone()), caller()).await;
            serde_json::to_value(answer.unwrap().0).unwrap()
        };
        let save = async |mut body: Value, delay: u64, expected: Option<Value>| {
            body["witness_base_delay_ms"] = json!(delay);
            if let Some(expected) = expected {
                body["expected_revision"] = expected;
            }
            let body = JsonBody(serde_json::from_value(body).unwrap());
            let answer = put_compute_config(State(state.clone()), caller(), body).await;
            answer.map(|Json(stored)| serde_json::to_value(stored).unwrap())
        };

        let both = read().await;
        let revision = both["revision"].clone();
        let first = save(both.clone(), 1_000, Some(revision.clone())).await;
        let refused = save(both.clone(), 2_000, Some(revision.clone())).await;
        assert!(
            matches!(refused, Err(ServerError::Conflict(_))),
            "{refused:?}"
        );
        let stored = read().await;
        assert_eq!(first.unwrap(), stored);
        assert_eq!(stored["witness_base_delay_ms"], 1_000);
        assert_ne!(stored["revision"], revision);

        // An older client sends back what it read, without an expectation, and saves as before.
        let older = save(both, 3_000, None).await.unwrap();
        assert_eq!(older["witness_base_delay_ms"], 3_000);
    }
}
