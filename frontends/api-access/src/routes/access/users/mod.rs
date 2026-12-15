//! Routes for user registration, profile reads and updates, lookup, and device management.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod device;
mod directory;
mod keys;
mod merge;
mod profile;
mod registration;
mod status;
mod token;
mod vault;

pub use self::device::{UserDeviceResponse, UserDevicesResponse};
pub use self::directory::{
    ListUsersQuery, ListUsersResponse, ResolveUserResult, ResolveUsersRequest, SearchUserResult,
    SearchUsersQuery, SearchUsersResponse, get_user, list_users, update_user,
};
pub use self::profile::{
    MergedUserResponse, UserGroupResponse, UserInfoResponse, UserPreferencesResponse,
    UserRealmResponse, UserRoleResponse,
};
pub use self::token::{TOKEN_EXPIRY_SECONDS, TokenQuery, ensure_active};
use crate::auth::OidcIdentity;
pub use crate::auth::{MIN_QUERY_CHARS, authorize_directory};
use crate::error::{ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::user::User;
use aruna_ops_identity::device_node::remove_node::{
    DeviceEvictionScope, RemoveNodeConfig, RemoveNodeError, RemoveNodeOperation,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::onboarding::delete_secret::{
    DeleteSecretError, DeleteSecretInput, DeleteSecretOperation,
};
use aruna_ops_identity::onboarding::list_secrets::{ListSecretsOperation, OnboardingSecretEntry};
use aruna_runner::driver::drive;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(registration::register_user))
        .routes(routes!(token::get_token))
        .routes(routes!(profile::get_user_info, profile::patch_user_info))
        .routes(routes!(directory::list_users))
        .routes(routes!(directory::search_users))
        .routes(routes!(directory::resolve_users))
        .routes(routes!(directory::get_user, directory::update_user))
        .routes(routes!(device::list_user_devices))
        .routes(routes!(device::revoke_user_device))
        .routes(routes!(device::evict_device))
        .merge(status::router())
        .merge(vault::router())
        .merge(keys::router())
        .merge(merge::router())
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GetUserResponse {
    pub user_id: String,
    pub name: String,
    pub subject_ids: Vec<String>,
    pub attributes: HashMap<String, String>,
}

impl From<User> for GetUserResponse {
    fn from(value: User) -> Self {
        GetUserResponse {
            name: value.name,
            user_id: value.user_id.to_string(),
            subject_ids: value.subject_ids,
            attributes: value.attributes,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UpdateUserRequest {
    pub name: Option<String>,
    #[serde(default)]
    pub set_attributes: HashMap<String, String>,
    #[serde(default)]
    pub remove_attributes: Vec<String>,
}

pub type PatchUserRequest = UpdateUserRequest;

async fn validate_oidc_provider(
    state: &Arc<ServerState>,
    token: &str,
) -> Result<
    (
        aruna_core::structs::identity::realm::OidcProviderConfig,
        OidcIdentity,
    ),
    ServerError,
> {
    let validator = state
        .oidc_validator()
        .map_err(|_| ServerError::Unauthorized)?;
    let selector = validator
        .token_selector(token)
        .map_err(|_| ServerError::Unauthorized)?;
    let provider = state
        .get_oidc_provider(&selector)
        .await
        .map_err(|_| ServerError::Unauthorized)?;
    let oidc_identity = validator
        .validate(&provider, token)
        .await
        .map_err(|_| ServerError::Unauthorized)?;
    Ok((provider, oidc_identity))
}

async fn validate_oidc_token(
    state: &Arc<ServerState>,
    token: &str,
) -> Result<OidcIdentity, ServerError> {
    validate_oidc_provider(state, token)
        .await
        .map(|(_, identity)| identity)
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

/// What an outstanding enrollment reads as. An unclaimed secret past its expiry
/// is dead whether or not a later request has pruned it, so it must never be
/// reported as an enrollment still in flight.
fn enrollment_status(claimed: bool, expires_at: u64, now: u64) -> &'static str {
    match (claimed, expires_at <= now) {
        (true, _) => "claimed",
        (false, true) => "expired",
        (false, false) => "pending",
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

/// Retires the redeemed secret and drops the device from the membership. The
/// secret goes first: it would otherwise resurface as an in-flight enrollment
/// once the device is no longer listed as a member.
async fn evict_node(
    state: &Arc<ServerState>,
    auth: &AuthContext,
    node_id: aruna_core::id::NodeId,
    scope: DeviceEvictionScope,
) -> ServerResult<()> {
    if let Some(enrollment_id) = claimed_enrollment(state, &node_id.to_string()).await? {
        delete_enrollment(state, enrollment_id).await?;
    }
    drive(
        RemoveNodeOperation::new(RemoveNodeConfig {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: auth.user_id,
                realm_id: auth.realm_id,
            },
            node_id,
            scope,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        RemoveNodeError::DeviceNotFound { .. } | RemoveNodeError::ConfigMissing => {
            ServerError::NotFound
        }
        RemoveNodeError::NotManagementNode => ServerError::Forbidden,
        RemoveNodeError::DeletionPending => {
            ServerError::Conflict("group deletion is pending; retry device removal".into())
        }
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(())
}

/// Enrollment whose secret this node claimed, so an eviction can retire it.
async fn claimed_enrollment(state: &Arc<ServerState>, node_id: &str) -> ServerResult<Option<Ulid>> {
    let claimed = secrets_where(state, |entry| {
        entry.state.claimed_node_id() == Some(node_id)
    });
    Ok((claimed.await?.into_iter().next()).map(|entry| entry.record.enrollment_id))
}

#[cfg(test)]
mod tests;
