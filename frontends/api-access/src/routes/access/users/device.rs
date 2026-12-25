//! Routes that list and revoke the caller's devices and let the realm administration evict one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::routes::onboarding::{authorize_onboarding_admin, enrollment_status};
use crate::server::state::ServerState;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::auth::checked_write::CheckedWrite;
use aruna_ops_identity::device_node::remove_node::{
    DeviceEvictionScope, RemoveNodeConfig, RemoveNodeError, RemoveNodeOperation,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::onboarding::delete_secret::{
    DeleteSecretError, DeleteSecretInput, DeleteSecretOperation,
};
use aruna_ops_identity::onboarding::list_secrets::{ListSecretsOperation, OnboardingSecretEntry};
use aruna_runner::driver::{drive, drive_retry};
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
        (status = 409, description = "A group deletion is pending, or concurrent realm configuration changes won every rerun of the removal; retry", body = ErrorResponse),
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
        (status = 409, description = "A group deletion is pending, or concurrent realm configuration changes won every rerun of the removal; retry", body = ErrorResponse),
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

/// The caller's devices, enrolled and still enrolling. A device's owner lives
/// in its membership kind, so the realm configuration is the authority here and
/// an outstanding enrollment secret only shows what has not landed yet.
async fn owned_devices(
    state: &Arc<ServerState>,
    owner: aruna_core::user::id::UserId,
) -> ServerResult<Vec<UserDeviceResponse>> {
    let config = drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        GetConfigError::DocumentNotFound => ServerError::NotFound,
        other => ServerError::InternalError(other.into()),
    })?;
    let mut devices = config
        .nodes
        .iter()
        .filter(|node| node.kind.owner() == Some(owner))
        .map(|node| UserDeviceResponse {
            id: node.node_id.clone(),
            node_id: Some(node.node_id.clone()),
            enrollment_id: None,
            status: "enrolled".to_string(),
            expires_at: None,
        })
        .collect::<Vec<_>>();

    let secrets = secrets_where(state, |entry| entry.record.mode.owner() == Some(owner)).await?;
    let now = aruna_clock::unix_timestamp_secs();
    for entry in secrets {
        if entry.record.mode.owner() != Some(owner) {
            continue;
        }
        let claimed = entry.state.claimed_node_id().map(str::to_string);
        if claimed
            .as_ref()
            .is_some_and(|node_id| devices.iter().any(|device| &device.id == node_id))
        {
            continue;
        }
        devices.push(UserDeviceResponse {
            id: entry.record.enrollment_id.to_string(),
            node_id: claimed.clone(),
            enrollment_id: Some(entry.record.enrollment_id.to_string()),
            status: enrollment_status(claimed.is_some(), entry.record.expires_at, now).to_string(),
            expires_at: Some(entry.record.expires_at),
        });
    }

    Ok(devices)
}

/// The onboarding secrets `keep` selects, read a page at a time.
async fn secrets_where(
    state: &Arc<ServerState>,
    keep: impl Fn(&OnboardingSecretEntry) -> bool,
) -> ServerResult<Vec<OnboardingSecretEntry>> {
    let (mut kept, mut after) = (Vec::new(), None);
    loop {
        let page = drive(ListSecretsOperation::new(after), &state.get_ctx())
            .await
            .map_err(|err| ServerError::InternalError(err.into()))?;
        kept.extend(page.entries.into_iter().filter(&keep));
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(kept),
        }
    }
}

async fn delete_enrollment(state: &Arc<ServerState>, enrollment_id: Ulid) -> ServerResult<()> {
    drive(
        DeleteSecretOperation::new(DeleteSecretInput { enrollment_id }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        DeleteSecretError::NotFound => ServerError::NotFound,
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(())
}

/// Drops the device from the membership and retires the secret it redeemed in one
/// transaction, so a refused removal keeps the secret and a removed device cannot replay it.
async fn evict_node(
    state: &Arc<ServerState>,
    auth: &AuthContext,
    node_id: aruna_core::id::NodeId,
    scope: DeviceEvictionScope,
) -> ServerResult<()> {
    let enrollments = claimed_enrollments(state, &node_id.to_string()).await?;
    let config = RemoveNodeConfig {
        actor: Actor {
            node_id: state.get_node_id(),
            user_id: auth.user_id,
            realm_id: auth.realm_id,
        },
        node_id,
        scope,
        enrollments,
    };
    // The right to remove a device of somebody else has to last until the removal is stored.
    let check = (scope == DeviceEvictionScope::RealmAdmin).then(|| CheckPermissionsConfig {
        auth_context: auth.clone(),
        path: format!("/{}/admin/onboarding", auth.realm_id),
        required_permission: Permission::WRITE,
    });
    // Inbound config changes write the rows the removal reads, so a lost commit reruns it.
    let removal = || CheckedWrite::new(check.clone(), RemoveNodeOperation::new(config.clone()));
    let removed = drive_retry(removal, &state.get_ctx(), node_id.as_bytes())
        .await
        .map_err(|err| match err {
            RemoveNodeError::DeviceNotFound { .. } | RemoveNodeError::ConfigMissing => {
                ServerError::NotFound
            }
            RemoveNodeError::NotManagementNode => ServerError::Forbidden,
            RemoveNodeError::DeletionPending => {
                ServerError::Conflict("group deletion is pending; retry device removal".into())
            }
            RemoveNodeError::StorageError(StorageError::TransactionConflict) => {
                ServerError::config_conflict()
            }
            other => ServerError::InternalError(other.into()),
        })?;
    removed.map(drop).ok_or(ServerError::Forbidden)
}

/// Every enrollment whose secret the node claimed, so an eviction retires them all.
async fn claimed_enrollments(state: &Arc<ServerState>, node_id: &str) -> ServerResult<Vec<Ulid>> {
    let claimed = secrets_where(state, |entry| {
        entry.state.claimed_node_id() == Some(node_id)
    });
    let entries = claimed.await?.into_iter();
    Ok(entries.map(|entry| entry.record.enrollment_id).collect())
}

#[cfg(test)]
#[path = "device_tests.rs"]
mod tests;
