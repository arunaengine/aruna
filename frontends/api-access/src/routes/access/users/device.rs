//! Routes that list and revoke the caller's devices and let the realm administration evict one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{delete_enrollment, evict_node, owned_devices};
use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::routes::onboarding::authorize_onboarding_admin;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_identity::device_node::remove_node::DeviceEvictionScope;
use axum::extract::{Path, State};
use axum::{Extension, Json};
use http::StatusCode;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use ulid::Ulid;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserDevicesResponse {
    pub devices: Vec<UserDeviceResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UserDeviceResponse {
    /// Identifier this device is addressed by: its node id once enrolled, its
    /// enrollment id while the secret is still outstanding.
    pub id: String,
    /// Node id, set once the device has joined the realm configuration.
    pub node_id: Option<String>,
    /// Enrollment id, set while an enrollment secret is still outstanding.
    pub enrollment_id: Option<String>,
    /// `enrolled`, `claimed`, `pending` or `expired`.
    pub status: String,
    /// Expiry of an outstanding enrollment secret, in Unix seconds.
    pub expires_at: Option<u64>,
}

#[utoipa::path(
    get,
    path = "/access/users/me/devices",
    tag = "access/users",
    summary = "List the calling user's devices",
    description = r#"Lists the devices the calling user has enrolled, plus the enrollments still in flight.

**Authentication**: realm bearer token without path restrictions. It always lists the caller's own
devices and takes no user id, so it grants no view of anybody else's.

**Behavior**
- An enrolled device is a realm member of kind `User` owned by the caller; it reads `enrolled` and
  is addressed by its node id.
- An enrollment whose secret is still outstanding reads `pending`, or `claimed` once a device has
  redeemed the secret but the realm configuration has not caught up; it is addressed by its
  enrollment id.
- An unclaimed enrollment past its `expires_at` reads `expired` and stays listed until a later mint
  or admin listing prunes it.
- An enrollment is dropped as soon as the device it claimed appears as a member, so one device is
  listed once.
- The realm configuration is the authority on ownership while outstanding secrets are this node's
  own state, so a device enrolled elsewhere appears once that configuration arrives here."#,
    responses(
        (
            status = 200,
            description = "The caller's enrolled devices and in-flight enrollments",
            body = UserDevicesResponse,
            example = json!({
                "devices": [
                    {
                        "id": "1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978",
                        "node_id": "1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978",
                        "enrollment_id": null,
                        "status": "enrolled",
                        "expires_at": null
                    },
                    {
                        "id": "01JABCDEF0123456789ABCDEFG",
                        "node_id": null,
                        "enrollment_id": "01JABCDEF0123456789ABCDEFG",
                        "status": "pending",
                        "expires_at": 1775748191
                    }
                ]
            })
        ),
        (status = 403, description = "Token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "This node holds no configuration document for its realm", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn list_user_devices(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
) -> ServerResult<(StatusCode, Json<UserDevicesResponse>)> {
    let devices = owned_devices(&state, auth.user_id).await?;
    Ok((StatusCode::OK, Json(UserDevicesResponse { devices })))
}

#[utoipa::path(
    delete,
    path = "/access/users/me/devices/{id}",
    tag = "access/users",
    summary = "Revoke one of the calling user's devices",
    description = r#"Revokes a device enrollment of the calling user, making its secret unredeemable from here on.

**Authentication**: realm bearer token without path restrictions. Only a device owned by the caller
can be revoked; a device owned by anybody else answers 404 rather than admitting it exists.

**Behavior**
- `id` is what `GET /access/users/me/devices` reported: an enrollment id while the enrollment is
  still in flight, or a node id once the device has joined.
- Revoking an in-flight enrollment deletes the enrollment record, so the secret can no longer be
  redeemed. It does not reach back into a completed enrollment.
- Evicting a device that already joined drops it from the realm configuration and retires the secret
  it redeemed. The change replicates like any other configuration change, and each node closes the
  device's open connections when it applies the new membership.
- Eviction is a realm configuration change, so a management node serves it and every other node
  relays the call to one."#,
    params(("id" = String, Path, description = "Enrollment id or node id of the device, as reported by `GET /access/users/me/devices`")),
    responses(
        (status = 204, description = "Device enrollment revoked, or the device evicted from the realm"),
        (status = 403, description = "Token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "No device of the calling user carries this id, including one an earlier call already revoked", body = ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = ErrorResponse),
        (status = 503, description = "Called on a node that is not a management node and no management node was reachable; code `no_management_node`", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn revoke_user_device(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(device_id): Path<String>,
) -> ServerResult<StatusCode> {
    let device = owned_devices(&state, auth.user_id)
        .await?
        .into_iter()
        .find(|device| device.id == device_id)
        .ok_or(ServerError::NotFound)?;
    if let Some(enrollment_id) = device.enrollment_id {
        let enrollment_id = Ulid::from_string(&enrollment_id).map_err(|_| ServerError::NotFound)?;
        delete_enrollment(&state, enrollment_id).await?;
        return Ok(StatusCode::NO_CONTENT);
    }

    let node_id =
        aruna_core::id::NodeId::from_str(&device.id).map_err(|_| ServerError::NotFound)?;
    evict_node(&state, &auth, node_id, DeviceEvictionScope::Owner).await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/access/devices/{node_id}",
    tag = "access/devices",
    summary = "Evict any enrolled device",
    description = r#"Evicts one enrolled user device from the realm on behalf of the realm's administration.

**Authentication**: realm bearer token with WRITE on the realm's onboarding administration path, the
same grant the onboarding administration routes carry, so the realm request policies constrain it
too. A management node serves it, and every other node relays the call to one.

**Behavior**
- The device is dropped from the realm configuration and the onboarding secret it redeemed is
  retired, so the eviction cannot be undone by replaying that secret.
- The change replicates like any other configuration change, and each node closes the device's open
  connections when it applies the new membership.
- Only an enrolled device is reachable here: a management or server node is not a device, so this
  route can never remove realm infrastructure.
- The owner's own `DELETE /access/users/me/devices/{id}` stays available and unchanged."#,
    params(("node_id" = String, Path, description = "Node id of the enrolled device to evict, as the realm configuration lists it")),
    responses(
        (status = 204, description = "Device evicted from the realm"),
        (status = 403, description = "The caller lacks WRITE on the realm's onboarding administration path", body = ErrorResponse),
        (status = 404, description = "No enrolled device carries this node id, including one an earlier call already evicted", body = ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = ErrorResponse),
        (status = 503, description = "Called on a node that is not a management node and no management node was reachable; code `no_management_node`", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn evict_device(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Path(node_id): Path<String>,
) -> ServerResult<StatusCode> {
    let auth = authorize_onboarding_admin(&state, auth).await?;
    let node_id = aruna_core::id::NodeId::from_str(&node_id).map_err(|_| ServerError::NotFound)?;
    evict_node(&state, &auth, node_id, DeviceEvictionScope::RealmAdmin).await?;

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
#[path = "device_tests.rs"]
mod tests;
