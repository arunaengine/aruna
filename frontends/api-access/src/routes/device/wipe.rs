//! Serves the owner route that erases this device's data and stops the node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::OwnerAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::device_wipe::{INCOMPLETE_EXIT_CODE, WIPED_EXIT_CODE};
use aruna_ops_identity::device_node::wipe::{
    WipeDeviceConfig, WipeDeviceError, WipeDeviceOperation,
};
use aruna_runner::driver::drive;

pub(super) fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(wipe_device))
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WipeDeviceRequest {
    /// This node's own id, typed back as confirmation.
    pub confirm_node_id: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WipeDeviceResponse {
    pub node_id: String,
    /// Process exit status the supervisor sees once the wipe completes. A wipe
    /// that leaves paths behind exits with 80 instead.
    pub exit_code: i32,
    /// Why this wipe cannot erase everything this node stores, when it cannot.
    /// It names the configured backends whose bytes stay where they are and the
    /// container jobs that still run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete_reason: Option<String>,
}

#[utoipa::path(
    post,
    path = "/device/wipe",
    tag = "device",
    summary = "Erase this device and stop the node",
    description = r#"Erases everything this device stores locally and stops the node.

**Authentication**: unrestricted realm bearer token belonging to the user this device is enrolled
for.

**Behavior**
- Realm-side eviction is a separate, earlier step: the desktop calls `DELETE /users/me/devices/{id}`
  on a management node so the realm drops the membership. This route only erases what the device
  holds.
- The node answers first, then runs its ordinary shutdown, erases the contents of its storage roots
  including the persisted identity, and exits 79 so a supervisor can tell an erased device from a
  crash or an ordinary stop.
- Exit 79 is claimed only when every root was emptied. A wipe that leaves paths behind logs them and
  exits 80: data may still be on disk, so the device must not be treated as erased.
- Every configured node-local filesystem backend is erased, including one relocated outside the
  store root. A backend this process cannot erase, such as object storage, is known before the wipe
  runs: the answer carries `incomplete_reason` and `exit_code` 80. The same holds for the folder in
  which Apptainer or Slurm keeps job logs, when it lies outside the erased roots.
- A container job or session that runs on this device is never stopped by a wipe. While one runs,
  nothing is erased: `incomplete_reason` names it and `exit_code` is 80. Cancel it, or let it end,
  and send the request again once the node is back.
- The storage roots themselves are kept, so a mounted volume stays mounted.
- Everything local is lost, including queued drafts, blobs and credentials. Re-enrolling mints a new
  node id.

**Limits**
- `confirm_node_id` must equal this node's own id."#,
    request_body(
        content = WipeDeviceRequest,
        description = "This node's own id, typed back as confirmation",
        example = json!({"confirm_node_id": "k5r2gmr7qeqfhqxhbpcpqoa2xhpqcrmr2vpxjqx3nvxfvbxvvrga"})
    ),
    responses(
        (status = 202, description = "The wipe is accepted; the node shuts down, erases its roots and exits", body = WipeDeviceResponse,
            example = json!({
                "node_id": "k5r2gmr7qeqfhqxhbpcpqoa2xhpqcrmr2vpxjqx3nvxfvbxvvrga",
                "exit_code": 79
            })),
        (status = 400, description = "Malformed body, or the confirmation does not name this node", body = ErrorResponse),
        (status = 404, description = "This node is not a user node and serves no device plane", body = ErrorResponse),
        crate::openapi::DeviceErrors
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn wipe_device(
    State(state): State<Arc<ServerState>>,
    _: OwnerAuth,
    JsonBody(request): JsonBody<WipeDeviceRequest>,
) -> ServerResult<(StatusCode, Json<WipeDeviceResponse>)> {
    let wipe = state.device_wipe().ok_or(ServerError::NotFound)?.clone();
    let node_id = drive(
        WipeDeviceOperation::new(WipeDeviceConfig {
            node_id: state.get_node_id(),
            confirm_node_id: request.confirm_node_id,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        WipeDeviceError::ConfirmationMismatch => ServerError::BadRequestReason(error.to_string()),
        other => ServerError::InternalError(other.into()),
    })?;
    // A job that ends during the stop must not let the wipe erase what this answer says it keeps.
    let running = state.jobs_runtime().external_jobs();
    if !running.is_empty() {
        wipe.keep_roots();
    }
    wipe.arm();
    // A backend this process cannot erase and a container job that outlives the stop are known
    // before the wipe runs, so the owner is told now rather than left to read a successful status.
    let mut reasons = Vec::new();
    if !wipe.unsupported().is_empty() {
        reasons.push(format!(
            "this device stores data on backends it cannot erase: {}",
            wipe.unsupported().join(", ")
        ));
    }
    if !running.is_empty() {
        let jobs: Vec<String> = running.iter().map(ToString::to_string).collect();
        reasons.push(format!(
            "nothing is erased while container jobs run on this device: {}",
            jobs.join(", ")
        ));
    }
    let incomplete_reason = (!reasons.is_empty()).then(|| reasons.join("; "));
    let exit_code = match incomplete_reason {
        Some(_) => INCOMPLETE_EXIT_CODE,
        None => WIPED_EXIT_CODE,
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(WipeDeviceResponse {
            node_id: node_id.to_string(),
            exit_code,
            incomplete_reason,
        }),
    ))
}
