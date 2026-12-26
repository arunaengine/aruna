//! Route that deactivates an account and removes its devices, or reactivates it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::user::id::UserId;
use aruna_ops_identity::users::account_status::AccountStatusConfig;
use aruna_ops_work::eviction::StatusEvictOperation;
use aruna_runner::driver::drive;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct AccountStatusRequest {
    /// `false` deactivates the account, `true` reactivates it.
    pub active: bool,
}

pub(super) fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(put_status))
}

#[utoipa::path(
    put,
    path = "/access/users/{id}/status",
    tag = "access/users",
    summary = "Deactivate or reactivate an account",
    description = r#"Sets whether an account may act in the realm.

**Authentication**: realm bearer token without path restrictions.
- A human account needs WRITE on `/{realm}/admin/config`; a service account needs WRITE on its
  group's `/{realm}/g/{group}/admin`. A service account never changes any account's status.
- Deactivating a user who owns enrolled devices also needs WRITE on `/{realm}/admin/onboarding`,
  the grant of `DELETE /access/devices/{node_id}`.

**Behavior**
- Deactivation denies, on every node, each bearer token, S3 credential and S3 session of the account
  issued up to five minutes after the change, and no new token is issued while it lasts.
- Deactivation also removes every enrolled device of the user from the realm and retires the
  enrollment secrets they redeemed. The user must enroll each device again.
- Deactivation also retires every other enrollment secret of the user that this management node
  holds, so none of them enrolls a device afterwards. Secrets another management node minted stay
  until they expire.
- Deactivation of a human account of this realm also stops its unfinished jobs, workflow runs and
  syncs, on each node by itself and within some minutes. A stopped sync reads as failed with the
  reason `account_deactivated` until its creator, once reactivated, resumes it. One that had nothing
  to copy meanwhile goes on by itself. Jobs and runs stay ended.
- Reactivation lets the account sign in again. Tokens and credentials whose issue time lies before
  the cutoff stay invalid, and so do share links from before the deactivation. New sign-ins and new
  share links work. Removed devices stay removed.
- Group memberships, roles and owned data stay as they are.
- Deactivation writes the cutoff, then removes the devices, then writes the status. If a later step
  fails, old credentials stay cut off while the account still counts as active; repeating the
  request completes it.
- Repeating the same change succeeds again.
- A management node serves this route, and every other node relays the call to one.

**Limits**
- An account holding the `realm_admin` role is never deactivated, so no node can remove the
  realm's administrators through this route; remove the role first. Reactivation is allowed.
- No device is removed while a group deletion is pending or while the device publishes distributed
  buckets. The request then answers 409 after the cutoff, and the account stays active."#,
    params(("id" = String, Path, description = "User id in the form `<ulid>@<realm>`")),
    request_body(
        content = AccountStatusRequest,
        example = json!({ "active": false })
    ),
    responses(
        (status = 204, description = "The account has the requested status"),
        (status = 400, description = "Malformed body, or the id is not a user id", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm, the caller is a service account, or the caller lacks the administration grant, or the onboarding grant when the user owns devices", body = ErrorResponse),
        (status = 404, description = "This node holds no account with that id", body = ErrorResponse),
        (status = 409, description = "The account holds the realm administrator role, or a device of the user is not removed because a group deletion is pending, the device publishes distributed buckets, or concurrent realm configuration changes won every rerun of the removal, or one of the user's enrollment secrets is not retired because concurrent enrollments won every rerun (retry)", body = ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = ErrorResponse),
        (status = 503, description = "The revocation set is at capacity (retryable), or no management node was reachable to serve the relayed call; code `no_management_node`", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn put_status(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(id): Path<String>,
    JsonBody(request): JsonBody<AccountStatusRequest>,
) -> ServerResult<StatusCode> {
    let target = UserId::from_string(&id).map_err(|_| ServerError::BadRequest)?;
    drive(
        StatusEvictOperation::new(AccountStatusConfig {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: auth.user_id,
                realm_id: auth.realm_id,
            },
            auth_context: auth,
            target,
            active: request.active,
            now: unix_timestamp_secs(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok(StatusCode::NO_CONTENT)
}
