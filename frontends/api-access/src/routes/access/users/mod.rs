//! Registers the user routes and holds the user types and OIDC checks its modules share.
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
use crate::error::{OidcError, ServerError};
use crate::server::state::ServerState;
use aruna_core::structs::identity::user::User;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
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
    let validator = state.oidc_validator().map_err(oidc_error)?;
    let selector = validator.token_selector(token).map_err(oidc_error)?;
    let provider = state
        .get_oidc_provider(&selector)
        .await
        .map_err(oidc_error)?;
    let oidc_identity = validator
        .validate(&provider, token)
        .await
        .map_err(oidc_error)?;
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

fn oidc_error(error: OidcError) -> ServerError {
    match error {
        OidcError::ProviderUnavailable | OidcError::Http(_) | OidcError::Serde(_) => {
            ServerError::ServiceUnavailableReason("sign-in provider is unavailable".to_string())
        }
        OidcError::NotConfigured
        | OidcError::ProviderNotFound
        | OidcError::UnsupportedAlgorithm
        | OidcError::MissingKeyId
        | OidcError::SigningNotFound
        | OidcError::MissingSubject
        | OidcError::Internal(_)
        | OidcError::Jwt(_) => ServerError::Unauthorized,
    }
}

#[cfg(test)]
mod tests;
