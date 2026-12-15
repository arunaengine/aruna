//! Routes that list, search and resolve the realm's users and read or update one by id.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::GetUserResponse;
use crate::auth::RealmAuth;
use crate::auth::ensure_permission;
use crate::auth::{MIN_QUERY_CHARS, authorize_directory};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::user::id::UserId;
use aruna_ops_identity::users::list_users::{ListUsersInput, ListUsersOperation};
use aruna_ops_identity::users::resolve_users::{ResolveUsersInput, ResolveUsersOperation};
use aruna_ops_identity::users::search_users::{SearchUsersInput, SearchUsersOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use http::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use utoipa::ToSchema;

const LIST_USERS_LIMIT: usize = 100;
const MAX_USERS_LIMIT: usize = 1_000;
const MAX_SEARCH_USERS: usize = 20;
const MAX_USER_IDS: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ListUsersQuery {
    pub limit: Option<usize>,
    pub start_after: Option<String>,
    /// Keeps users whose name, user id or any attribute value contains this text.
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ListUsersResponse {
    pub users: Vec<GetUserResponse>,
    pub next_start_after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchUsersQuery {
    pub q: String,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub start_after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchUserResult {
    pub user_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchUsersResponse {
    pub users: Vec<SearchUserResult>,
    pub next_start_after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResolveUsersRequest {
    pub user_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResolveUserResult {
    pub user_id: String,
    pub name: String,
    /// Only attributes the user explicitly marks public.
    pub attributes: HashMap<String, String>,
    /// Set for a merged account: the primary it resolves to, whose name and attributes are shown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merged_into: Option<String>,
}

#[utoipa::path(
    get,
    path = "/access/users",
    tag = "access/users",
    summary = "List the users of this realm",
    description = r#"Pages this realm's user documents in user id order.

**Authentication**: realm bearer token with READ on the realm's user administration path. The realm
request policies are evaluated as well and may deny a read the role grant alone would allow.

**Behavior**
- This is a node-local read of replicated documents, so a user registered on another node appears
  once it arrives here.
- Every entry is the full user document including its attributes.
- Pagination is cursor based: `next_start_after` repeats the last returned user id, and its absence
  means the end of the listing was reached.
- `q` keeps only users whose name, user id or any attribute value contains it, ignoring case.
  Private names and attributes such as email addresses match too. A blank `q` lists every user.

**Limits**
- `limit` defaults to 100 and is clamped into 1 to 1000."#,
    params(
        ("limit" = Option<usize>, Query, description = "Page size; defaults to 100 and is clamped into 1 to 1000"),
        ("start_after" = Option<String>, Query, description = "Exclusive cursor: the `next_start_after` of the previous page; omit it to start at the first user"),
        ("q" = Option<String>, Query, description = "Case-insensitive text matched against each user's name, user id and attribute values, private ones included; blank or omitted lists every user")
    ),
    responses(
        (
            status = 200,
            description = "One page of this realm's users held by this node, with the cursor for the next",
            body = ListUsersResponse,
            example = json!({
                "users": [
                    {
                        "user_id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                        "name": "Alice Example",
                        "subject_ids": ["YXJ1bmEtZXhhbXBsZS1vaWRjLXN1YmplY3QtMDAwMDA"],
                        "attributes": {
                            "email": "user@example.test",
                            "orcid": "0000-0002-1825-0097"
                        }
                    }
                ],
                "next_start_after": "01JB2C3D4E5F6G7H8J9KABCDEF@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA"
            })
        ),
        (status = 400, description = "The `start_after` cursor is not a user id", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or the caller lacks READ on the realm's user administration path", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_users(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<ListUsersQuery>,
) -> ServerResult<(StatusCode, Json<ListUsersResponse>)> {
    let realm_id = state.get_realm_id();

    let limit = query
        .limit
        .unwrap_or(LIST_USERS_LIMIT)
        .clamp(1, MAX_USERS_LIMIT);
    ensure_permission(
        &state,
        &auth,
        format!("/{realm_id}/admin/u/**"),
        Permission::READ,
    )
    .await?;

    let output = drive(
        ListUsersOperation::new(ListUsersInput {
            auth_context: auth,
            self_realm_id: realm_id,
            limit,
            start_after: query.start_after,
            query: query.q,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        aruna_ops_identity::users::list_users::ListUsersError::Unauthorized => {
            ServerError::Forbidden
        }
        aruna_ops_identity::users::list_users::ListUsersError::ConversionError(_) => {
            ServerError::BadRequest
        }
        aruna_ops_identity::users::list_users::ListUsersError::AuthorizationError(_) => {
            ServerError::Forbidden
        }
        other => ServerError::InternalError(other.into()),
    })?;

    Ok((
        StatusCode::OK,
        Json(ListUsersResponse {
            users: output.users.into_iter().map(Into::into).collect(),
            next_start_after: output.next_start_after,
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/access/users/search",
    tag = "access/users",
    summary = "Search public user profile fields",
    description = r#"Searches public profile fields of users in this realm.

**Authentication**: unrestricted realm bearer token. Realm request policies may deny the read.

**Behavior**
- Matches public names and explicitly public attributes case insensitively. Private fields never
  participate in matching. Names are public by default; other attributes are private by default.
- Returns user ids and public display names. A private name is replaced by the user id.
- Reads this node's replicated user directory. Pagination uses `next_start_after`.
- `q` must contain at least 2 trimmed characters. `limit` defaults to 20, clamped to 1 to 20."#,
    params(
        ("q" = String, Query, description = "Substring matched against public profile fields; at least 2 characters"),
        ("limit" = Option<usize>, Query, description = "Page size; defaults to 20 and is clamped into 1 to 20"),
        ("start_after" = Option<String>, Query, description = "Exclusive cursor: the `next_start_after` of the previous page; omit it to start at the first user")
    ),
    responses(
        (
            status = 200,
            description = "One page of matching users, reduced to user id and display name, with the cursor for the next",
            body = SearchUsersResponse,
            example = json!({
                "users": [
                    {
                        "user_id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                        "name": "Alice Example"
                    }
                ],
                "next_start_after": null
            })
        ),
        (status = 400, description = "The query is shorter than 2 characters after trimming, or the `start_after` cursor is not a user id", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or the token is path-restricted, or realm policy denies the read", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn search_users(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<SearchUsersQuery>,
) -> ServerResult<(StatusCode, Json<SearchUsersResponse>)> {
    let realm_id = state.get_realm_id();
    let q = query.q.trim().to_string();
    if q.chars().count() < MIN_QUERY_CHARS {
        return Err(ServerError::BadRequest);
    }
    let limit = query
        .limit
        .unwrap_or(MAX_SEARCH_USERS)
        .clamp(1, MAX_SEARCH_USERS);
    if let Some(start_after) = &query.start_after {
        UserId::from_string(start_after).map_err(|_| ServerError::BadRequest)?;
    }
    authorize_directory(&state, &auth, None).await?;

    let output = drive(
        SearchUsersOperation::new(SearchUsersInput {
            realm_id,
            query: q,
            limit,
            start_after: query.start_after,
            exact_name: false,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| ServerError::InternalError(err.into()))?;

    Ok((
        StatusCode::OK,
        Json(SearchUsersResponse {
            users: output
                .users
                .into_iter()
                .map(|user| SearchUserResult {
                    user_id: user.user_id.to_string(),
                    name: user.name,
                })
                .collect(),
            next_start_after: output.next_start_after,
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/access/users/resolve",
    tag = "access/users",
    summary = "Resolve user ids to directory entries",
    description = r#"Resolves a batch of user ids to directory entries held by this node.

**Authentication**: unrestricted realm bearer token. Realm request policies may deny the read.

**Behavior**
- Duplicate ids collapse and ids unknown to this node are dropped silently, so the result may be
  shorter than the request and carries no positional mapping; match the entries by user id.
- Only explicitly public attributes are returned. Names default to public; a private name is
  replaced by the user id.
- The response body is a JSON array, not an object.
- A merged account keeps its own `user_id` and shows the name and public attributes of its
  primary, which `merged_into` names.

**Limits**
- At most 100 user ids per request."#,
    request_body(
        content = ResolveUsersRequest,
        description = "Up to 100 user ids, each in the form `<ulid>@<realm>`. Duplicates are collapsed and unknown ids are omitted from the result.",
        example = json!({
            "user_ids": [
                "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                "01JB2C3D4E5F6G7H8J9KABCDEF@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA"
            ]
        })
    ),
    responses(
        (
            status = 200,
            description = "Directory entries for the ids this node could resolve, with only their public attributes",
            body = [ResolveUserResult],
            example = json!([
                {
                    "user_id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                    "name": "Alice Example",
                    "attributes": {
                        "orcid": "0000-0002-1825-0097",
                        "affiliation": "Example University"
                    }
                }
            ])
        ),
        (status = 400, description = "More than 100 user ids were sent, or an entry is not a user id", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or the token is path-restricted, or realm policy denies the read", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn resolve_users(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Json(request): Json<ResolveUsersRequest>,
) -> ServerResult<(StatusCode, Json<Vec<ResolveUserResult>>)> {
    let realm_id = state.get_realm_id();
    if request.user_ids.len() > MAX_USER_IDS {
        return Err(ServerError::BadRequest);
    }
    let user_ids = request
        .user_ids
        .iter()
        .map(|user_id| UserId::from_string(user_id).map_err(|_| ServerError::BadRequest))
        .collect::<ServerResult<Vec<_>>>()?;
    authorize_directory(&state, &auth, None).await?;

    let output = drive(
        ResolveUsersOperation::new(ResolveUsersInput { realm_id, user_ids }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| ServerError::InternalError(err.into()))?;

    Ok((
        StatusCode::OK,
        Json(
            output
                .users
                .into_iter()
                .map(|user| ResolveUserResult {
                    user_id: user.user_id.to_string(),
                    name: user.name,
                    attributes: user.attributes,
                    merged_into: user.merged_into.map(|id| id.to_string()),
                })
                .collect(),
        ),
    ))
}

#[cfg(test)]
#[path = "resolve_tests.rs"]
mod tests;
