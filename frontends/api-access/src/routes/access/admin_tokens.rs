//! Routes for group and realm administrators to list and revoke the tokens of others.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::auth::{ensure_permission, parse_group_id, permission_granted};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::actor;
use crate::routes::access::groups::ensure_group_admin;
use crate::routes::access::sessions::unix_rfc3339;
use crate::server::state::ServerState;
use aruna_api_core::routes::management_relay::relay_management;
use aruna_clock::unix_timestamp_secs;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::NEVER_EXPIRES_SECS;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::access::tokens::TokenCursor;
use aruna_ops_data::s3::access::tokens::list::{GroupTokensConfig, ListTokensOperation};
use aruna_ops_data::s3::access::tokens::revoke::{
    RevokeTarget, RevokeTokensConfig, RevokeTokensOperation,
};
use aruna_ops_data::s3::access::tokens::{GroupToken, TokenKind, TokenStatus};
use aruna_ops_identity::users::revoke_all::RevokeAllConfig;
use aruna_ops_work::eviction::{EvictionError, RevokeEvictOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

/// Default and largest page of the token listing.
pub(crate) const TOKEN_PAGE: (u32, u32) = (100, 1_000);

/// The route that revokes every token of a user, as the relay names it.
const USER_TOKENS: &str = "/access/users/{id}/tokens";

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(list_group_tokens))
        .routes(routes!(revoke_group_token))
        .routes(routes!(revoke_member_tokens))
        .routes(routes!(revoke_user_tokens))
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct GroupTokenResponse {
    /// `session`, `s3_credential` or `s3_session`.
    pub kind: String,
    /// Session id or access key id; never a secret.
    pub id: String,
    pub owner: String,
    pub created_at: Option<String>,
    /// `null` for an S3 credential that lasts until it is revoked.
    pub expires_at: Option<String>,
    pub last_used_at: Option<String>,
    /// `active`, `expired` or `revoked`.
    pub status: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct GroupTokensResponse {
    pub tokens: Vec<GroupTokenResponse>,
    /// Pass back as `cursor` for the next page; absent after the last page.
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct TokenPageQuery {
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct RevocationResponse {
    /// Active tokens this node held that were revoked.
    pub revoked: usize,
    /// The member is a service account of the group and lost every token on every node.
    pub all_tokens: bool,
}

#[utoipa::path(
    get,
    path = "/access/groups/{id}/tokens",
    tag = "access/groups",
    summary = "List tokens that grant group access",
    description = r#"Lists the tokens this node holds that grant access to the group.

**Authentication**: realm bearer token without path restrictions, with WRITE on the group's
`/{realm}/g/{group}/admin` or on the realm's `/{realm}/admin/groups`. Service accounts are refused.

**Behavior**
- `session` entries are bearer sessions of the group's service accounts. `s3_credential` and
  `s3_session` entries are S3 keys of any user that are bound to the group.
- Personal bearer sessions of members are not listed: they are bound to the user, not the group.
- Tokens issued before their owner's revocation cutoff are listed as `revoked`.
- `expires_at` is `null` for an S3 credential that lasts until it is revoked.
- No secret, token or token hash is ever returned.
- `session` entries cannot be revoked through the group routes, because a service account's
  session may reach other groups.
- Tokens come a page at a time: sessions first, then S3 credentials, then S3 sessions. Pass
  `next_cursor` back as `cursor` for the next page. A page holds at most `limit` tokens, except
  that one service account's sessions are never split, and it may be empty while a cursor follows.

**Limits**
- Sessions and S3 keys live on the node that issued them, so each node lists only its own.
- `last_used_at` is known only for S3 sessions."#,
    params(
        ("id" = String, Path, description = "Group id as a 26-character ULID"),
        ("cursor" = Option<String>, Query, description = "Opaque `next_cursor` of the previous page; omit for the first page"),
        ("limit" = Option<u32>, Query, description = "Tokens per page; defaults to 100 and is clamped to the range 1-1000")
    ),
    responses(
        (status = 200, description = "The group's tokens held by this node", body = GroupTokensResponse,
            example = json!({
                "tokens": [{
                    "kind": "s3_credential",
                    "id": "01JAKEY0123456789ABCDEFGHJ",
                    "owner": "01JUSER01ABCDEFGHJKMNPQRST@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                    "created_at": "2026-04-09T12:00:00Z",
                    "expires_at": "2027-04-09T12:00:00Z",
                    "last_used_at": null,
                    "status": "active"
                }],
                "next_cursor": "AQExSkFLRVkwMTIzNDU2Nzg5QUJDREVGR0hK"
            })),
        (status = 400, description = "The group id is not a ULID, or the cursor is invalid", body = ErrorResponse),
        (status = 403, description = "Token is path-restricted or belongs to another realm, or the caller does not administer the group", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_group_tokens(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(group_id): Path<String>,
    Query(query): Query<TokenPageQuery>,
) -> ServerResult<(StatusCode, Json<GroupTokensResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let cursor = parse_cursor(query.cursor.as_deref())?;
    let (default, largest) = TOKEN_PAGE;
    let limit = query.limit.unwrap_or(default).clamp(1, largest) as usize;
    ensure_group_admin(&state, &auth, group_id).await?;
    let page = drive(
        ListTokensOperation::new(GroupTokensConfig {
            auth_context: auth,
            group_id,
            now: unix_timestamp_secs(),
            cursor,
            limit,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok((
        StatusCode::OK,
        Json(GroupTokensResponse {
            tokens: page.tokens.into_iter().map(token_response).collect(),
            next_cursor: page
                .next
                .map(|cursor| aruna_core::cursor::encode(cursor.to_bytes())),
        }),
    ))
}

#[utoipa::path(
    delete,
    path = "/access/groups/{id}/tokens/{kind}/{token_id}",
    tag = "access/groups",
    summary = "Revoke one token of a group",
    description = r#"Revokes one token this node holds that grants access to the group.

**Authentication**: as for `GET /access/groups/{id}/tokens`.

**Behavior**
- An S3 credential or S3 session bound to the group is deleted on this node, where it lives.
- A token that is already expired or revoked is left as it is, and `revoked` is 0.
- A bearer `session` is refused with 409: a service account's session may reach other groups, so
  only a user administrator ends it, with `DELETE /access/users/{id}/tokens`.

**Limits**
- Only S3 tokens this node holds can be revoked here."#,
    params(
        ("id" = String, Path, description = "Group id as a 26-character ULID"),
        ("kind" = String, Path, description = "`session`, `s3_credential` or `s3_session`"),
        ("token_id" = String, Path, description = "Session id or access key id as listed")
    ),
    responses(
        (status = 200, description = "The token is revoked", body = RevocationResponse,
            example = json!({ "revoked": 1, "all_tokens": false })),
        (status = 400, description = "Invalid group id or token kind", body = ErrorResponse),
        (status = 403, description = "Token is path-restricted or belongs to another realm, or the caller does not administer the group", body = ErrorResponse),
        (status = 404, description = "This node holds no such token of the group", body = ErrorResponse),
        (status = 409, description = "The token is a bearer session, which is not confined to the group", body = ErrorResponse),
        (status = 503, description = "The revocation set is at capacity; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn revoke_group_token(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((group_id, kind, token_id)): Path<(String, String, String)>,
) -> ServerResult<(StatusCode, Json<RevocationResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let kind = parse_kind(&kind)?;
    let target = RevokeTarget::Token { kind, id: token_id };
    let response = run_revocation(&state, auth, group_id, target).await?;
    Ok((StatusCode::OK, Json(response)))
}

#[utoipa::path(
    delete,
    path = "/access/groups/{id}/members/{user_id}/tokens",
    tag = "access/groups",
    summary = "Revoke a member's access to a group",
    description = r#"Revokes every token this node holds that binds one member to the group.

**Authentication**: as for `GET /access/groups/{id}/tokens`.

**Behavior**
- For a person, the S3 credentials and S3 sessions bound to this group are revoked. Their own
  bearer sessions and their access to other groups stay untouched.
- For a service account of this group, every token it holds and every share link it made is ended
  on every node through its revocation cutoff, and `all_tokens` is true. Its sessions may reach
  other groups, so this needs WRITE on `/{realm}/admin/u/{user}` as well; a group administrator
  without it gets 409.
- Group membership is not changed; remove the member separately.

**Limits**
- S3 keys on other nodes are revoked only by calling this route there as well."#,
    params(
        ("id" = String, Path, description = "Group id as a 26-character ULID"),
        ("user_id" = String, Path, description = "User id in the form `<ulid>@<realm>`")
    ),
    responses(
        (status = 200, description = "The member's group tokens are revoked", body = RevocationResponse,
            example = json!({ "revoked": 2, "all_tokens": false })),
        (status = 400, description = "Invalid group or user id", body = ErrorResponse),
        (status = 403, description = "Token is path-restricted or belongs to another realm, or the caller does not administer the group", body = ErrorResponse),
        (status = 409, description = "The member is a service account of the group and the caller is no user administrator", body = ErrorResponse),
        (status = 503, description = "The revocation set is at capacity; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn revoke_member_tokens(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((group_id, user_id)): Path<(String, String)>,
) -> ServerResult<(StatusCode, Json<RevocationResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let member = UserId::from_string(&user_id).map_err(|_| ServerError::BadRequest)?;
    let path = format!("/{}/admin/u/{member}", auth.realm_id);
    let account_wide = permission_granted(&state, &auth, path, Permission::WRITE).await?;
    let target = RevokeTarget::Member {
        user: member,
        account_wide,
    };
    let response = run_revocation(&state, auth, group_id, target).await?;
    Ok((StatusCode::OK, Json(response)))
}

#[utoipa::path(
    delete,
    path = "/access/users/{id}/tokens",
    tag = "access/tokens",
    summary = "Revoke every token of a user",
    description = r#"Ends every bearer token, S3 credential, S3 session and share link of a user on every node.

**Authentication**: realm bearer token without path restrictions and with WRITE on
`/{realm}/admin/u/{user}`, which realm administrators hold. When the user owns enrolled devices,
the caller also needs WRITE on `/{realm}/admin/onboarding`, the grant of
`DELETE /access/devices/{node_id}`.

**Behavior**
- The user's revocation cutoff moves to now, so every token issued up to now is refused, and it
  reaches the other nodes with the realm configuration.
- Every share link the user made up to now is closed on every node and stays closed. Links made
  afterwards work.
- Every enrolled device of the user is then removed from the realm, and the enrollment secrets
  they redeemed are retired. The user must enroll each device again.
- Every other enrollment secret of the user that the serving management node holds is retired
  too, so none of them enrolls a device afterwards. Secrets that another management node minted
  stay until they expire.
- A management node serves this route, and every other node relays the call to one.
- The account stays active: the user can sign in again and gets new tokens.
- Revoking one's own tokens also ends the token of this request.
- If a device is not removed, the tokens stay revoked; repeating the request removes the rest.

**Limits**
- Accounts of other realms cannot be targeted.
- No device is removed while a group deletion is pending or while the device publishes distributed
  buckets. The request then answers 409 after the cutoff."#,
    params(("id" = String, Path, description = "User id in the form `<ulid>@<realm>`")),
    responses(
        (status = 204, description = "Every token issued so far is revoked, the user's share links are closed and the user's devices are removed"),
        (status = 400, description = "The id is not a user id", body = ErrorResponse),
        (status = 403, description = "Token is path-restricted or belongs to another realm, the target is of another realm, or the caller lacks WRITE on the user's administration path, or on the onboarding administration path when the user owns devices", body = ErrorResponse),
        (status = 409, description = "The tokens are revoked, but a device of the user is not removed because a group deletion is pending, the device publishes distributed buckets, or concurrent realm configuration changes won every rerun of the removal, or one of the user's enrollment secrets is not retired because concurrent enrollments won every rerun (retry)", body = ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = ErrorResponse),
        (status = 503, description = "The revocation set is at capacity (retryable), or no management node was reachable to serve the relayed call; code `no_management_node`", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn revoke_user_tokens(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
    request: Request,
) -> ServerResult<Response> {
    let target = UserId::from_string(&id).map_err(|_| ServerError::BadRequest)?;
    let path = format!("/{}/admin/u/{target}", auth.realm_id);
    ensure_permission(&state, &auth, path, Permission::WRITE).await?;
    // Only a management node holds enrollment secrets, so it alone can retire the user's.
    if !state.is_management_node() {
        return Ok(relay_management(&state, USER_TOKENS, request).await);
    }
    let revoked = drive(
        RevokeEvictOperation::new(RevokeAllConfig {
            actor: actor(&state, &auth),
            auth_context: auth,
            target,
            now: unix_timestamp_secs(),
        }),
        &state.get_ctx(),
    )
    .await;
    match revoked {
        Ok(()) => Ok(StatusCode::NO_CONTENT.into_response()),
        // The user owns devices and only a management node removes them; nothing is written yet.
        Err(EvictionError::NotManagementNode) => {
            Ok(relay_management(&state, USER_TOKENS, request).await)
        }
        Err(error) => Err(error.into()),
    }
}

fn parse_cursor(cursor: Option<&str>) -> ServerResult<Option<TokenCursor>> {
    cursor
        .map(|cursor| {
            aruna_core::cursor::decode(cursor)
                .ok()
                .and_then(|bytes| TokenCursor::from_bytes(&bytes))
                .ok_or_else(|| ServerError::BadRequestReason("invalid cursor".to_string()))
        })
        .transpose()
}

fn token_response(token: GroupToken) -> GroupTokenResponse {
    GroupTokenResponse {
        kind: kind_name(token.kind).to_string(),
        id: token.id,
        owner: token.owner.to_string(),
        created_at: token.created_at.map(unix_rfc3339),
        expires_at: (token.expires_at < NEVER_EXPIRES_SECS).then(|| unix_rfc3339(token.expires_at)),
        last_used_at: token.last_used_at.map(unix_rfc3339),
        status: match token.status {
            TokenStatus::Active => "active",
            TokenStatus::Expired => "expired",
            TokenStatus::Revoked => "revoked",
        }
        .to_string(),
    }
}

fn kind_name(kind: TokenKind) -> &'static str {
    match kind {
        TokenKind::Session => "session",
        TokenKind::S3Credential => "s3_credential",
        TokenKind::S3Session => "s3_session",
    }
}

fn parse_kind(kind: &str) -> ServerResult<TokenKind> {
    match kind {
        "session" => Ok(TokenKind::Session),
        "s3_credential" => Ok(TokenKind::S3Credential),
        "s3_session" => Ok(TokenKind::S3Session),
        _ => Err(ServerError::BadRequestReason(
            "kind must be session, s3_credential or s3_session".to_string(),
        )),
    }
}

async fn run_revocation(
    state: &ServerState,
    auth: AuthContext,
    group_id: ulid::Ulid,
    target: RevokeTarget,
) -> ServerResult<RevocationResponse> {
    ensure_group_admin(state, &auth, group_id).await?;
    let revocation = drive(
        RevokeTokensOperation::new(RevokeTokensConfig {
            actor: actor(state, &auth),
            auth_context: auth.clone(),
            group_id,
            target,
            now: unix_timestamp_secs(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    if revocation.credentials > 0 {
        crate::routes::storage::abe::records::epoch_due(state, &auth, Some(group_id)).await;
    }
    Ok(RevocationResponse {
        revoked: revocation.revoked,
        all_tokens: revocation.all_tokens,
    })
}
