//! Routes that read and update the caller's own profile with its roles, groups and preferences.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PatchUserRequest, UserInfoResponse, build_user_response};
use crate::auth::TokenAuth;
use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::Actor;
use aruna_ops_identity::users::update_user::{UpdateUserInput, UpdateUserOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use http::StatusCode;
use std::sync::Arc;

#[utoipa::path(
    get,
    path = "/access/users/me",
    tag = "access/users",
    summary = "Get the calling user's profile",
    description = r#"Describes the calling user: profile, realm roles, group roles and UI preferences.

**Authentication**: realm bearer token without path restrictions. It always describes the caller and
takes no user id.

**Behavior**
- Preferences are derived from the caller's `ui.theme`, `ui.preferred_profile_path`,
  `ui.favourite_metadata_ids` (a comma separated list) and `ui.dashboard_scope` (`personal` or
  `realm`, absent when unset or unknown) attributes.
- Group membership is collected from the groups this node holds, so a group that has not arrived
  here yet is missing.
- A federated session gets a record built from its token: the full user id, the display name
  (or the user id when none is known), no attributes and the roles this realm assigned."#,
    responses(
        (
            status = 200,
            description = "The caller's user document, realm roles, group roles and UI preferences",
            body = UserInfoResponse,
            example = json!({
                "user": {
                    "user_id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                    "name": "Alice Example",
                    "subject_ids": ["YXJ1bmEtZXhhbXBsZS1vaWRjLXN1YmplY3QtMDAwMDA"],
                    "attributes": {
                        "email": "user@example.test",
                        "orcid": "0000-0002-1825-0097",
                        "ui.theme": "dark",
                        "ui.preferred_profile_path": "datasets/proteomics",
                        "ui.favourite_metadata_ids": "01JMETADATA0123456789ABCDE"
                    }
                },
                "realm": {
                    "realm_id": "YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                    "roles": [
                        {
                            "role_id": "01JR0123456789ABCDEFGHJKMN",
                            "name": "realm-admin",
                            "permissions": {"/YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA/admin/**": "Write"},
                            "assigned_users": ["01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA"]
                        }
                    ]
                },
                "groups": [
                    {
                        "group_id": "01JGRP00123456789ABCDEFGHJ",
                        "display_name": "Proteomics",
                        "roles": [
                            {
                                "role_id": "01JR0123456789ABCDEFGHJKMP",
                                "name": "group-writer",
                                "permissions": {"/YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA/g/01JGRP00123456789ABCDEFGHJ/**": "Write"},
                                "assigned_users": ["01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA"]
                            }
                        ]
                    }
                ],
                "linked_logins": [],
                "merged_user_ids": [],
                "merged_users": [],
                "preferences": {
                    "preferred_profile_path": "datasets/proteomics",
                    "favourite_metadata_ids": ["01JMETADATA0123456789ABCDE"],
                    "theme": "dark",
                    "dashboard_scope": "personal"
                }
            })
        ),
        (status = 403, description = "Token belongs to another realm, or is path-restricted", body = ErrorResponse),
        (status = 404, description = "This node holds no user document for the caller, which can happen while a registration made elsewhere is still replicating", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn get_user_info(
    State(state): State<Arc<ServerState>>,
    TokenAuth(auth): TokenAuth,
) -> ServerResult<(StatusCode, Json<UserInfoResponse>)> {
    Ok((
        StatusCode::OK,
        Json(build_user_response(&state, auth).await?),
    ))
}

#[utoipa::path(
    patch,
    path = "/access/users/me",
    tag = "access/users",
    summary = "Update the calling user's profile",
    description = r#"Updates the calling user's display name and attributes and returns the refreshed profile.

**Authentication**: realm bearer token without path restrictions. It always writes the caller's own
user document and takes no user id.

**Behavior**
- Fields left out change nothing, and removals are applied before sets, so a key named in both ends
  up set to the new value.
- Profile visibility uses `profile.visibility.<field>` attributes set to `public` or `private`.
  Names default to public; other attributes default to private.
- UI preferences are ordinary attributes: `ui.theme`, `ui.preferred_profile_path`,
  `ui.favourite_metadata_ids` as a comma separated list, and `ui.dashboard_scope`.
- The write is durable here and reaches the other realm nodes through document sync.

**Limits**
- The name is trimmed and must be 1 to 256 characters.
- An attribute key is ASCII letters, digits, dot, underscore, hyphen or colon of at most 128 bytes.
- Keys starting with `aruna-engine.org/` hold the account status and are rejected here.
- An attribute value is at most 4096 bytes and carries no control characters.
- A user holds at most 128 attributes."#,
    request_body(
        content = PatchUserRequest,
        description = "Optional new display name, attributes to set and attribute keys to remove. Send only what changes.",
        example = json!({
            "name": "Alice Example",
            "set_attributes": {
                "ui.theme": "dark",
                "orcid": "0000-0002-1825-0097"
            },
            "remove_attributes": ["ui.preferred_profile_path"]
        })
    ),
    responses(
        (
            status = 200,
            description = "The caller's profile after the update, with realm roles, group roles and the recomputed preferences",
            body = UserInfoResponse,
            example = json!({
                "user": {
                    "user_id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                    "name": "Alice Example",
                    "subject_ids": ["YXJ1bmEtZXhhbXBsZS1vaWRjLXN1YmplY3QtMDAwMDA"],
                    "attributes": {
                        "email": "user@example.test",
                        "orcid": "0000-0002-1825-0097",
                        "ui.theme": "dark"
                    }
                },
                "realm": {
                    "realm_id": "YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                    "roles": []
                },
                "groups": [
                    {
                        "group_id": "01JGRP00123456789ABCDEFGHJ",
                        "display_name": "Proteomics",
                        "roles": [
                            {
                                "role_id": "01JR0123456789ABCDEFGHJKMP",
                                "name": "group-writer",
                                "permissions": {"/YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA/g/01JGRP00123456789ABCDEFGHJ/**": "Write"},
                                "assigned_users": ["01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA"]
                            }
                        ]
                    }
                ],
                "linked_logins": [],
                "merged_user_ids": [],
                "merged_users": [],
                "preferences": {
                    "preferred_profile_path": null,
                    "favourite_metadata_ids": [],
                    "theme": "dark",
                    "dashboard_scope": null
                }
            })
        ),
        (status = 400, description = "The name is out of range, an attribute key or value is rejected, or the user would hold more than 128 attributes", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or is path-restricted", body = ErrorResponse),
        (status = 404, description = "This node holds no user document for the caller", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn patch_user_info(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Json(request): Json<PatchUserRequest>,
) -> ServerResult<(StatusCode, Json<UserInfoResponse>)> {
    let realm_id = state.get_realm_id();

    drive(
        UpdateUserOperation::new(UpdateUserInput {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: auth.user_id,
                realm_id,
            },
            auth_context: auth.clone(),
            self_realm_id: realm_id,
            user_id: auth.user_id.to_string(),
            name: request.name,
            set_attributes: request.set_attributes,
            remove_attributes: request.remove_attributes,
            system: false,
            alias: None,
            subject: None,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| match err {
        aruna_ops_identity::users::update_user::UpdateUserError::Unauthorized => {
            ServerError::Forbidden
        }
        aruna_ops_identity::users::update_user::UpdateUserError::UserNotFound => {
            ServerError::NotFound
        }
        aruna_ops_identity::users::update_user::UpdateUserError::InvalidUserName
        | aruna_ops_identity::users::update_user::UpdateUserError::InvalidAttributeKey(_)
        | aruna_ops_identity::users::update_user::UpdateUserError::InvalidAttributeValue(_)
        | aruna_ops_identity::users::update_user::UpdateUserError::TooManyAttributes
        | aruna_ops_identity::users::update_user::UpdateUserError::ConversionError(_) => {
            ServerError::BadRequest
        }
        aruna_ops_identity::users::update_user::UpdateUserError::AuthorizationError(_) => {
            ServerError::Forbidden
        }
        other => ServerError::InternalError(other.into()),
    })?;

    Ok((
        StatusCode::OK,
        Json(build_user_response(&state, auth).await?),
    ))
}
