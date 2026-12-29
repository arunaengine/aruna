//! Routes to create and list a group's service accounts and to issue their tokens.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::auth::parse_group_id;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::routes::access::credentials::{
    CreatePathRestriction, CreateS3Response, authorize_credential_issuance,
    build_credential_restrictions, credential_expiry, mint_key, retry_seed, serialize_restrictions,
    token_refusal,
};
use crate::routes::access::sessions::{CreateSessionResponse, session_restrictions, unix_rfc3339};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs;
use aruna_core::structs::identity::auth::{Actor, AuthContext, SessionKind, SessionRef};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::access::create::{CreateUserConfig, CreateUserError, CreateUserOperation};
use aruna_ops_identity::auth::bearer_token::UserCutoffOperation;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::session::create::{
    CreateSessionConfig, CreateSessionOperation, MAX_SESSION_TTL, bound_session_expiry,
};
use aruna_ops_identity::users::service_account::check::{
    ServiceCheckConfig, ServiceCheckOperation,
};
use aruna_ops_identity::users::service_account::create::{
    CreateServiceConfig, CreateServiceError, CreateServiceOperation,
};
use aruna_ops_identity::users::service_account::list::{ListServiceError, ListServiceOperation};
use aruna_ops_work::plugins::account::PluginAccount;
use aruna_runner::driver::{drive, drive_retry};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

const SERVICE_LABEL: &str = "service account";

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(create_account, list_accounts))
        .routes(routes!(create_token))
        .routes(routes!(create_credential))
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct CreateServiceRequest {
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct ServiceAccountResponse {
    pub id: String,
    pub name: String,
    pub active: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct ListServiceResponse {
    pub accounts: Vec<ServiceAccountResponse>,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct ServiceTokenRequest {
    pub expires_in_seconds: Option<u64>,
    pub path_restrictions: Option<Vec<CreatePathRestriction>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct ServiceCredentialRequest {
    /// Lifetime in seconds, at least 60; without it the credential lasts until it is revoked.
    pub expires_in_seconds: Option<u64>,
    pub path_restrictions: Option<Vec<CreatePathRestriction>>,
}

fn account_response(user: User) -> ServiceAccountResponse {
    ServiceAccountResponse {
        active: !user.is_deactivated(),
        id: user.user_id.to_string(),
        name: user.name,
    }
}

#[utoipa::path(
    post,
    path = "/access/groups/{id}/service-accounts",
    tag = "access/service-accounts",
    summary = "Create a service account",
    description = r#"Creates a service account that the group owns.

**Authentication**: realm bearer token without path restrictions and with WRITE on the group's
`/{realm}/g/{group}/admin`. A service account never creates another one.

**Behavior**
- A service account is a user without any login; it acts only through bearer tokens issued at
  `POST /access/groups/{id}/service-accounts/{account_id}/tokens` and S3 credentials issued at
  `POST /access/groups/{id}/service-accounts/{account_id}/credentials`.
- It starts without roles. Add it to the group's roles like any member, and it never gains more
  than those roles grant.
- Deactivate it with `PUT /access/users/{id}/status`, which group administrators may call for the
  group's service accounts.

**Limits**
- The name is trimmed and must be 1 to 256 bytes."#,
    params(("id" = String, Path, description = "Group ULID")),
    request_body(content = CreateServiceRequest, example = json!({ "name": "Nightly import" })),
    responses(
        (status = 201, description = "The new service account", body = ServiceAccountResponse,
            example = json!({
                "id": "01JCNCTR0123456789ABCDEFGH@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                "name": "Nightly import",
                "active": true
            })),
        (status = 400, description = "Malformed body, the group id or the name is invalid", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or from another realm, the caller is a service account, or the caller is no group administrator", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
async fn create_account(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(group_id): Path<String>,
    JsonBody(request): JsonBody<CreateServiceRequest>,
) -> ServerResult<(StatusCode, Json<ServiceAccountResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let user = drive(
        CreateServiceOperation::new(CreateServiceConfig {
            install: None,
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: auth.user_id,
                realm_id: auth.realm_id,
            },
            user_id: UserId::local(Ulid::generate(), auth.realm_id),
            auth_context: auth,
            group_id,
            name: request.name,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        CreateServiceError::Unauthorized => ServerError::Forbidden,
        CreateServiceError::InvalidName => {
            ServerError::BadRequestReason("the name must be 1 to 256 bytes".to_string())
        }
        error => ServerError::InternalError(error.into()),
    })?;
    Ok((StatusCode::CREATED, Json(account_response(user))))
}

#[utoipa::path(
    get,
    path = "/access/groups/{id}/service-accounts",
    tag = "access/service-accounts",
    summary = "List a group's service accounts",
    description = r#"Lists the service accounts the group owns, deactivated ones included.

**Authentication**: realm bearer token without path restrictions and with WRITE on the group's
`/{realm}/g/{group}/admin`. A service account never lists them."#,
    params(("id" = String, Path, description = "Group ULID")),
    responses(
        (status = 200, description = "The group's service accounts", body = ListServiceResponse,
            example = json!({ "accounts": [{
                "id": "01JCNCTR0123456789ABCDEFGH@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                "name": "Nightly import",
                "active": true
            }] })),
        (status = 400, description = "The group id is invalid", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or from another realm, the caller is a service account, or the caller is no group administrator", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
async fn list_accounts(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(group_id): Path<String>,
) -> ServerResult<(StatusCode, Json<ListServiceResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let accounts = drive(ListServiceOperation::new(auth, group_id), &state.get_ctx())
        .await
        .map_err(|error| match error {
            ListServiceError::Unauthorized => ServerError::Forbidden,
            error => ServerError::InternalError(error.into()),
        })?;
    let accounts = accounts.into_iter().map(account_response).collect();
    Ok((StatusCode::OK, Json(ListServiceResponse { accounts })))
}

#[utoipa::path(
    post,
    path = "/access/groups/{id}/service-accounts/{account_id}/tokens",
    tag = "access/service-accounts",
    summary = "Issue a service account token",
    description = r#"Issues a bearer token that acts as the service account and returns it once.

**Authentication**: realm bearer token without path restrictions and with WRITE on the group's
`/{realm}/g/{group}/admin`. A service account never issues tokens for another one.

**Behavior**
- The token carries the service account's identity and roles, never the caller's.
- `path_restrictions` narrows it like at `POST /access/sessions`, checked against the service
  account's own access.
- The service account renews the token itself at `GET /access/token`, keeping its restrictions.
- The token is an `api` session of the service account with the label `service account`.

**Limits**
- The lifetime is at most 24 hours, which is also the default."#,
    params(
        ("id" = String, Path, description = "Group ULID"),
        ("account_id" = String, Path, description = "Service account id in the form `<ulid>@<realm>`")
    ),
    request_body(
        content = ServiceTokenRequest,
        example = json!({
            "expires_in_seconds": 3600,
            "path_restrictions": [{ "pattern": "g/01JCNCTR0123456789ABCDEFGH/data/**", "permission": "READ" }]
        })
    ),
    responses(
        (status = 201, description = "Token issued; it is shown only here", body = CreateSessionResponse,
            example = json!({
                "session_id": "01JCNCTR0123456789ABCDEFGJ",
                "kind": "api",
                "label": "service account",
                "token": "EXAMPLE-SESSION-TOKEN-PLACEHOLDER",
                "expires_at": "2026-04-09T12:00:00Z"
            })),
        (status = 400, description = "Malformed body, invalid ids, lifetime or restrictions", body = ErrorResponse),
        (status = 403, description = "The caller may not administer the group's service accounts, or a scope exceeds the service account's access", body = ErrorResponse),
        (status = 404, description = "The group owns no service account with that id", body = ErrorResponse),
        (status = 409, description = "The service account is deactivated, or holds 256 active sessions", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
async fn create_token(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((group_id, account_id)): Path<(String, String)>,
    JsonBody(request): JsonBody<ServiceTokenRequest>,
) -> ServerResult<(StatusCode, Json<CreateSessionResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let account_id = UserId::from_string(&account_id).map_err(|_| ServerError::BadRequest)?;
    refuse_plugin_account(&state, account_id).await?;
    drive(
        ServiceCheckOperation::new(ServiceCheckConfig {
            auth_context: auth.clone(),
            group_id,
            target: Some(account_id),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    let account = AuthContext {
        user_id: account_id,
        realm_id: auth.realm_id,
        path_restrictions: None,
        session: None,
    };
    let restrictions = session_restrictions(&state, &account, request.path_restrictions).await?;
    let cutoff = drive(
        UserCutoffOperation::new(auth.realm_id, &account_id).sessions(),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    let now = unix_timestamp_secs().max(cutoff.unwrap_or(0));
    let expiry = bound_session_expiry(now, request.expires_in_seconds, now + MAX_SESSION_TTL)
        .map_err(ServerError::from)?;
    let created = drive(
        CreateSessionOperation::new(CreateSessionConfig {
            time: now,
            expiry,
            user_id: account_id,
            realm_id: auth.realm_id,
            node_capabilities: state.node_capabilities().clone(),
            kind: SessionKind::Api,
            label: Some(SERVICE_LABEL.to_string()),
            name: None,
            restrictions,
            via: None,
            auth_time: None,
            cutoff,
        })
        .issued_by(auth.user_id, Some(group_id)),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok((
        StatusCode::CREATED,
        Json(CreateSessionResponse {
            session_id: created.session.sid,
            kind: created.session.kind.to_string(),
            label: created.session.label.unwrap_or_default(),
            token: created.token.expose().to_string(),
            expires_at: unix_rfc3339(created.session.expires_at),
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/access/groups/{id}/service-accounts/{account_id}/credentials",
    tag = "access/service-accounts",
    summary = "Issue a service account S3 credential",
    description = r#"Issues an S3 credential that acts as the service account and returns its secret once.

**Authentication**: as for `POST /access/groups/{id}/service-accounts/{account_id}/tokens`.

**Behavior**
- The credential belongs to the service account and is bound to the group, like one the account
  creates at `POST /access/credentials`. Each S3 request is judged by the account's roles at that
  time, narrowed by `path_restrictions`, which take the same patterns as that route and are
  checked against the account's own access.
- It works only on the node that issued it. Call the node whose S3 endpoint the client will use;
  the group token routes of that node list and revoke it.
- Without `expires_in_seconds` it does not expire, and its lifetime never depends on the caller's
  bearer token, so a client that cannot renew a session can keep one static key pair.
- Removing the account from the group or reducing its roles narrows what the key can do as the
  authorization change reaches this node, but the key itself stays valid. Only revoking it at
  `DELETE /access/groups/{id}/tokens/s3_credential/{access_key_id}` or
  `DELETE /access/credentials/{access_key_id}`, or deactivating the account, ends it; the node then
  deletes it.
- The issuance is recorded in this node's audit as `service_credential_issued`, with the caller as
  actor, the account as target and the access key id as `session_id`.

**Limits**
- The optional lifetime is at least 60 seconds and has no upper bound.
- At most 50 restrictions; the account holds at most 16 active credentials on this node, and one
  without an expiry counts until it is revoked.
- Encrypted buckets read while locked need a token credential, which this route does not issue."#,
    params(
        ("id" = String, Path, description = "Group ULID"),
        ("account_id" = String, Path, description = "Service account id in the form `<ulid>@<realm>`")
    ),
    request_body(
        content = ServiceCredentialRequest,
        example = json!({
            "path_restrictions": [{ "pattern": "shared-bucket/elabftw/**", "permission": "WRITE" }]
        })
    ),
    responses(
        (status = 201, description = "Credential issued; `access_secret` is shown only here", body = CreateS3Response,
            example = json!({
                "access_key_id": "01JAKEY0123456789ABCDEFGHJ",
                "access_secret": "<one-time-secret-shown-only-in-this-response>"
            })),
        (status = 400, description = "Malformed body, invalid ids, lifetime or restrictions", body = ErrorResponse),
        (status = 403, description = "The caller may not administer the group's service accounts, the account has no usable access to the group's data, or a restriction exceeds it", body = ErrorResponse),
        (status = 404, description = "The group owns no service account with that id", body = ErrorResponse),
        (status = 409, description = "The service account is deactivated, acts for a plugin install, or holds 16 active credentials", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
async fn create_credential(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((group_id, account_id)): Path<(String, String)>,
    JsonBody(request): JsonBody<ServiceCredentialRequest>,
) -> ServerResult<(StatusCode, Json<CreateS3Response>)> {
    let group_id = parse_group_id(&group_id)?;
    let account_id = UserId::from_string(&account_id).map_err(|_| ServerError::BadRequest)?;
    refuse_plugin_account(&state, account_id).await?;
    drive(
        ServiceCheckOperation::new(ServiceCheckConfig {
            auth_context: auth.clone(),
            group_id,
            target: Some(account_id),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    if request
        .path_restrictions
        .as_ref()
        .is_some_and(|scopes| scopes.len() > aruna_core::permission_path::MAX_TOKEN_RESTRICTIONS)
    {
        return Err(ServerError::BadRequest);
    }
    let account = AuthContext {
        user_id: account_id,
        realm_id: auth.realm_id,
        path_restrictions: None,
        session: None,
    };
    let root = group_permission_path(auth.realm_id, group_id, state.get_node_id());
    let scopes =
        build_credential_restrictions(&account, &state, &root, request.path_restrictions).await?;
    authorize_credential_issuance(&account, &state, group_id, scopes.as_deref()).await?;
    let path_restrictions = scopes.as_deref().map(serialize_restrictions);
    if let Some(scopes) = path_restrictions.as_deref()
        && aruna_core::permission_path::validate_restriction_limits(scopes).is_err()
    {
        return Err(ServerError::BadRequest);
    }
    let expiry = credential_expiry(SystemTime::now(), request.expires_in_seconds, None)?;
    let operation = CreateUserOperation::new_with_key(
        CreateUserConfig {
            user_identity: account_id,
            group_id,
            expiry,
            path_restrictions,
            issued_by: *state.get_node_id().as_bytes(),
            session: auth.session.as_ref().map(SessionRef::id_and_kind),
        },
        mint_key(&state, &account_id).await?,
        state.credential_encryption_key().clone(),
    )
    .with_issuer(auth.user_id);
    let (access_key_id, secret, _) =
        drive_retry(|| operation.clone(), &state.get_ctx(), &retry_seed())
            .await
            .map_err(|error| match error {
                CreateUserError::LimitReached => {
                    ServerError::Conflict("active credential limit reached".to_string())
                }
                error => token_refusal(error),
            })?;
    Ok((
        StatusCode::CREATED,
        Json(CreateS3Response {
            access_key_id,
            access_secret: secret.expose().to_string(),
            key_requests: Vec::new(),
        }),
    ))
}

/// Refuses member, role, admin and token changes of a plugin account; its install manages it.
pub async fn refuse_plugin_account(state: &ServerState, user_id: UserId) -> ServerResult<()> {
    match drive(PluginAccount(user_id), &state.get_ctx()).await {
        Ok(false) => Ok(()),
        Ok(true) => Err(ServerError::Conflict(
            "the account acts for a plugin install; change the install instead".into(),
        )),
        Err(error) => Err(ServerError::InternalError(error.0.into())),
    }
}

/// Refuses deleting the role a plugin install computed for its account.
pub async fn refuse_plugin_role(state: &ServerState, role_id: Ulid) -> ServerResult<()> {
    let config = drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))?;
    match config
        .installs
        .iter()
        .any(|install| install.role_id == role_id)
    {
        false => Ok(()),
        true => Err(ServerError::Conflict(
            "the role belongs to a plugin install; change its grants instead".into(),
        )),
    }
}

#[cfg(test)]
#[path = "service_accounts_tests.rs"]
mod tests;
