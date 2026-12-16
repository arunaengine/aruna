//! Route that issues a realm bearer token to the caller and refuses deactivated accounts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::validate_oidc_token;
use crate::auth::bearer_token;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs as now_timestamp;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, SessionKind};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::token_subject::SubjectCheckOperation;
use aruna_ops_identity::session::create::{CreateSessionConfig, CreateSessionError};
use aruna_ops_identity::session::limit::MakeRoomOperation;
use aruna_ops_identity::users::get_oidc::{GetOidcError, GetOidcInput, GetOidcOperation};
use aruna_ops_identity::users::read_document::{ReadUserError, ReadUserOperation};
use aruna_runner::driver::drive;
use aruna_wire::users::GetTokenResponse;
use axum::extract::{Query, State};
use axum::{Extension, Json};
use http::{HeaderMap, StatusCode};
use serde::Deserialize;
use std::sync::Arc;

pub const TOKEN_EXPIRY_SECONDS: u64 = 24 * 60 * 60;

#[derive(Debug, Deserialize)]
pub struct TokenQuery {
    /// Shorter token lifetime in seconds; at most 24 hours.
    pub expires_in_seconds: Option<u64>,
}

#[utoipa::path(
    get,
    path = "/access/token",
    tag = "access/tokens",
    summary = "Issue a realm bearer token",
    description = r#"Mints a realm bearer token for the calling user, valid for 24 hours or `expires_in_seconds`.

**Authentication**: a realm bearer token, which refreshes itself, or an
OIDC token from a configured issuer whose subject has been registered at
`POST /access/users/register`. The token is always minted for the caller and never on behalf of
somebody else.

**Behavior**
- The token preserves a bound session's kind; an OIDC or unbound caller receives a `portal` session.
- A federated session is refused; it ends with its lifetime and cannot be renewed.
- The token keeps the path restrictions of the presented token, so renewal never widens access.
- An OIDC login keeps the provider's verified `auth_time`, not the exchange time.
- The token is returned in this response only, so a lost one has to be reissued here.

**Limits**
- At most 256 active sessions per user. Issuance prunes expired and revoked sessions first; when
  256 active ones remain, the user's oldest sessions are signed out to make room. A service
  account is refused with 409 instead, so its other sessions keep working."#,
    params(("expires_in_seconds" = Option<u64>, Query, description = "Token lifetime in seconds, 1 to 86400; defaults to 86400")),
    responses(
        (
            status = 200,
            description = "A freshly issued realm bearer token for the caller, shown only here",
            body = GetTokenResponse,
            example = json!({
                "token": "<aruna-access-token>"
            })
        ),
        (status = 401, description = "Missing or invalid bearer token, or no account is registered for the presented OIDC subject (code `account_missing`)", body = ErrorResponse),
        (status = 403, description = "The user is deactivated, an alias of the canonical user of that OIDC subject, or the caller holds a federated session", body = ErrorResponse),
        (status = 400, description = "`expires_in_seconds` is 0", body = ErrorResponse),
        (status = 409, description = "A service account holds 256 active sessions, or no room could be made", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn get_token(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Extension(auth): Extension<Option<AuthContext>>,
    Query(query): Query<TokenQuery>,
) -> ServerResult<(StatusCode, Json<GetTokenResponse>)> {
    let (user_id, kind, restrictions, auth_time) = match auth {
        Some(aruna_ctx) => {
            if aruna_ctx
                .session
                .as_ref()
                .is_some_and(|session| session.kind == SessionKind::Federated)
            {
                return Err(ServerError::Forbidden);
            }
            ensure_token_subject(&state, aruna_ctx.user_id).await?;
            let kind = aruna_ctx
                .session
                .as_ref()
                .map_or(SessionKind::Portal, |session| session.kind);
            // Renewal keeps the primary login time, so it never makes a login look fresh.
            let token = bearer_token(&headers).ok_or(ServerError::Unauthorized)?;
            let claims = state
                .decode_token(token)
                .await
                .map_err(|_| ServerError::Unauthorized)?;
            let restrictions = aruna_ctx.path_restrictions;
            (aruna_ctx.user_id, kind, restrictions, claims.auth_time)
        }
        None => {
            let token = bearer_token(&headers).ok_or(ServerError::Unauthorized)?;
            let oidc_identity = validate_oidc_token(&state, token).await?;
            let user = drive(
                GetOidcOperation::new(GetOidcInput {
                    issuer: oidc_identity.issuer,
                    subject_id: oidc_identity.subject_id,
                }),
                &state.get_ctx(),
            )
            .await
            .map_err(|err| match err {
                GetOidcError::UserNotFound => ServerError::Refused(
                    StatusCode::UNAUTHORIZED,
                    "account_missing",
                    "no account is registered for this sign-in".to_string(),
                ),
                other => ServerError::InternalError(other.into()),
            })?;
            (
                user.user_id,
                SessionKind::Portal,
                None,
                oidc_identity.auth_time,
            )
        }
    };

    ensure_active(&state, user_id).await?;
    let now = now_timestamp();
    let expiry = aruna_ops_identity::session::create::bound_session_expiry(
        now,
        query.expires_in_seconds,
        now.saturating_add(TOKEN_EXPIRY_SECONDS),
    )
    .map_err(ServerError::from)?;
    let token = issue_user_session(&state, user_id, expiry, kind, restrictions, auth_time).await?;

    Ok((StatusCode::OK, Json(GetTokenResponse { token })))
}

/// Refuses new tokens for a deactivated account; an account this node does not know passes.
pub async fn ensure_active(state: &ServerState, user_id: UserId) -> ServerResult<()> {
    match drive(ReadUserOperation::new(user_id), &state.get_ctx()).await {
        Ok(user) if user.is_deactivated() => Err(ServerError::Forbidden),
        Ok(_) | Err(ReadUserError::NotFound) => Ok(()),
        Err(error) => Err(ServerError::InternalError(error.into())),
    }
}

async fn ensure_token_subject(state: &Arc<ServerState>, user_id: UserId) -> ServerResult<()> {
    drive(SubjectCheckOperation::new(user_id), &state.get_ctx())
        .await
        .map_err(ServerError::from)
}

async fn issue_user_session(
    state: &Arc<ServerState>,
    user_id: UserId,
    expiry: u64,
    kind: SessionKind,
    restrictions: Option<Vec<PathRestriction>>,
    auth_time: Option<u64>,
) -> ServerResult<String> {
    let config = CreateSessionConfig {
        time: now_timestamp(),
        expiry,
        user_id,
        realm_id: state.get_realm_id(),
        node_capabilities: state.node_capabilities().clone(),
        kind,
        label: None,
        name: None,
        restrictions,
        via: None,
        auth_time,
        cutoff: None,
    };
    let created = drive(
        MakeRoomOperation::new(state.get_node_id(), config),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        CreateSessionError::LimitReached { .. } => {
            ServerError::Conflict("active session limit reached".to_string())
        }
        error => ServerError::InternalError(error.into()),
    })?;
    Ok(created.token.expose().to_string())
}
