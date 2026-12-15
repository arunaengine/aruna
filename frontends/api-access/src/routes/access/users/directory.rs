//! Routes that list, search and resolve the realm's users and read or update one by id.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::GetUserResponse;
use crate::auth::RealmAuth;
use crate::auth::ensure_permission;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::Permission;
use aruna_ops_identity::users::list_users::{ListUsersInput, ListUsersOperation};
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
