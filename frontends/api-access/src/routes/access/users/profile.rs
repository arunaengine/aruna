//! Routes that read and update the caller's own profile with its roles, groups and preferences.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{GetUserResponse, PatchUserRequest};
use crate::auth::TokenAuth;
use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Role, SessionKind};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmAuthorizationDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use aruna_ops_identity::document_repository::{GetGroupConfig, GetGroupOperation};
use aruna_ops_identity::groups::list_groups::ListGroupOperation;
use aruna_ops_identity::realm::read_authorization::ReadAuthorizationOperation;
use aruna_ops_identity::users::read_document::{ReadUserError, ReadUserOperation};
use aruna_ops_identity::users::update_user::{UpdateUserInput, UpdateUserOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use ulid::Ulid;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = UserInfoRoleResponse)]
pub struct UserRoleResponse {
    pub role_id: String,
    pub name: String,
    pub permissions: HashMap<String, String>,
    pub assigned_users: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = UserInfoRealmResponse)]
pub struct UserRealmResponse {
    pub realm_id: String,
    pub roles: Vec<UserRoleResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = UserInfoGroupResponse)]
pub struct UserGroupResponse {
    pub group_id: String,
    pub display_name: String,
    pub roles: Vec<UserRoleResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = UserInfoPreferencesResponse)]
pub struct UserPreferencesResponse {
    pub preferred_profile_path: Option<String>,
    pub favourite_metadata_ids: Vec<String>,
    pub theme: Option<String>,
    /// Which dashboard section leads: `personal` or `realm`. Absent when the
    /// attribute is unset or carries an unknown value.
    pub dashboard_scope: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = GetUserInfoResponse)]
pub struct UserInfoResponse {
    pub user: GetUserResponse,
    /// Logins of other realms that open sessions of this account, for removal.
    pub linked_logins: Vec<String>,
    /// Secondary accounts merged into this one; their ids resolve to this account.
    pub merged_user_ids: Vec<String>,
    /// The same secondary accounts with their own names, in the order of `merged_user_ids`.
    pub merged_users: Vec<MergedUserResponse>,
    pub realm: UserRealmResponse,
    pub groups: Vec<UserGroupResponse>,
    pub preferences: UserPreferencesResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct MergedUserResponse {
    pub user_id: String,
    /// The secondary account's own name; null when this node holds no record of it.
    pub name: Option<String>,
}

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

pub(super) async fn build_user_response(
    state: &ServerState,
    auth: AuthContext,
) -> ServerResult<UserInfoResponse> {
    if auth.realm_id != state.get_realm_id() || auth.path_restrictions.is_some() {
        return Err(ServerError::Forbidden);
    }
    let user = match auth.session.as_ref() {
        // An unlinked federated user has no record here; the token's name stands in for it.
        Some(session) if session.kind == SessionKind::Federated && session.via.is_none() => User {
            user_id: auth.user_id,
            name: session
                .name
                .clone()
                .unwrap_or_else(|| auth.user_id.to_string()),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: Default::default(),
        },
        _ => read_current_user(state, auth.user_id).await?,
    };
    let preferences = preferences_from_attributes(&user.attributes);
    let realm_roles = collect_realm_roles(read_realm_authorization(state).await?, auth.user_id);
    let groups = collect_group_memberships(state, auth.user_id).await?;
    let linked_logins = crate::auth::linked_logins(&user).linked_logins;
    let mut merged_users = Vec::new();
    for user_id in user.merged_user_ids() {
        let name = match drive(ReadUserOperation::new(user_id), &state.get_ctx()).await {
            Ok(merged) => Some(merged.name),
            Err(ReadUserError::NotFound) => None,
            Err(error) => return Err(ServerError::from(error)),
        };
        merged_users.push(MergedUserResponse {
            user_id: user_id.to_string(),
            name,
        });
    }
    let merged_user_ids = merged_users
        .iter()
        .map(|merged| merged.user_id.clone())
        .collect();

    Ok(UserInfoResponse {
        linked_logins,
        merged_user_ids,
        merged_users,
        user: user.into(),
        realm: UserRealmResponse {
            realm_id: state.get_realm_id().to_string(),
            roles: realm_roles,
        },
        groups,
        preferences,
    })
}

async fn read_current_user(state: &ServerState, user_id: UserId) -> ServerResult<User> {
    drive(ReadUserOperation::new(user_id), &state.get_ctx())
        .await
        .map_err(ServerError::from)
}

fn preferences_from_attributes(attributes: &HashMap<String, String>) -> UserPreferencesResponse {
    UserPreferencesResponse {
        preferred_profile_path: attributes.get("ui.preferred_profile_path").cloned(),
        favourite_metadata_ids: attributes
            .get("ui.favourite_metadata_ids")
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        theme: attributes.get("ui.theme").cloned(),
        dashboard_scope: attributes
            .get("ui.dashboard_scope")
            .map(|value| value.trim())
            .filter(|value| matches!(*value, "personal" | "realm"))
            .map(ToOwned::to_owned),
    }
}

fn collect_realm_roles(
    auth_doc: Option<RealmAuthorizationDocument>,
    user_id: UserId,
) -> Vec<UserRoleResponse> {
    auth_doc
        .into_iter()
        .flat_map(|document| document.roles)
        .filter(|(_, role)| role.assigned_users.contains(&user_id))
        .map(|(role_id, role)| map_user_role(role_id, role))
        .collect()
}

fn map_user_role(role_id: Ulid, role: Role) -> UserRoleResponse {
    UserRoleResponse {
        role_id: role_id.to_string(),
        name: role.name,
        permissions: role
            .permissions
            .iter()
            .map(|(path, permission)| (path.clone(), permission.to_string()))
            .collect(),
        assigned_users: role
            .assigned_users
            .iter()
            .map(|user| user.to_string())
            .collect(),
    }
}

async fn read_realm_authorization(
    state: &ServerState,
) -> ServerResult<Option<RealmAuthorizationDocument>> {
    drive(
        ReadAuthorizationOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)
}

async fn collect_group_memberships(
    state: &ServerState,
    user_id: UserId,
) -> ServerResult<Vec<UserGroupResponse>> {
    let groups = drive(ListGroupOperation::new(), &state.get_ctx())
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let mut memberships = Vec::new();
    for Group { group_id, .. } in groups {
        let (group, auth_doc) = drive(
            GetGroupOperation::new(GetGroupConfig { group_id }),
            &state.get_ctx(),
        )
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
        let roles = collect_group_roles(auth_doc, user_id);
        if roles.is_empty() {
            continue;
        }
        memberships.push(UserGroupResponse {
            group_id: group.group_id.to_string(),
            display_name: group.display_name,
            roles,
        });
    }
    Ok(memberships)
}

fn collect_group_roles(
    auth_doc: GroupAuthorizationDocument,
    user_id: UserId,
) -> Vec<UserRoleResponse> {
    auth_doc
        .roles
        .into_iter()
        .filter(|(_, role)| role.assigned_users.contains(&user_id))
        .map(|(role_id, role)| map_user_role(role_id, role))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::preferences_from_attributes;

    #[test]
    fn decodes_dashboard_scope() {
        // Only the two documented values decode; anything else reads as unset.
        let scope = |value: &str| {
            preferences_from_attributes(&std::collections::HashMap::from([(
                "ui.dashboard_scope".to_string(),
                value.to_string(),
            )]))
            .dashboard_scope
        };
        assert_eq!(scope("personal").as_deref(), Some("personal"));
        assert_eq!(scope(" realm ").as_deref(), Some("realm"));
        assert_eq!(scope("everything"), None);
        assert_eq!(
            preferences_from_attributes(&std::collections::HashMap::new()).dashboard_scope,
            None
        );
    }
}
