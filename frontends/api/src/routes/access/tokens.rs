//! Route that records a realm bearer token in the replicated revocation set.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::RealmAuth;
use crate::auth::{ValidatedBearer, claims_for_revocation, ensure_permission};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::user_origin;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs;
use aruna_core::auth::{bearer_token_hash, valid_revocation_expiry};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::fanout_types::forwarded_bearer;
use aruna_ops_identity::auth::revoke_token::{
    RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenError, RevokeTokenOperation,
};
use aruna_ops_identity::forward::token::ForwardRevokeOperation;
use aruna_runner::driver::drive;
use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(revoke_token))
}

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema)]
pub struct RevokeTokenRequest {
    pub token: String,
}

#[utoipa::path(
    post,
    path = "/access/tokens/revoke",
    tag = "access/tokens",
    summary = "Revoke a realm bearer token",
    description = r#"Records a bearer token of this realm in the replicated revocation set.

**Authentication**: realm bearer token. Revoking one's own token is self-service, except that a
path-restricted token may only revoke the very token it presented; every other revocation needs
WRITE on the token owner's `/{realm_id}/admin/u/{user_id}` path.

**Behavior**
- A user node forwards the revocation to a management or server peer under the caller's own token,
  which is where the permission is checked.
- The revocation takes effect here before the response and reaches the other realm nodes with the
  realm configuration through document sync, so 204 is not proof that every node already refuses the
  token.
- Revoking the same token again is accepted and answers 204 again.

**Limits**
- The token in the body must be a well-formed, signed bearer token of this realm whose remaining
  lifetime still fits the retained revocation window."#,
    request_body(
        content = RevokeTokenRequest,
        description = "The bearer token to revoke, as issued, not its hash",
        example = json!({
            "token": "<aruna-access-token-to-revoke>"
        })
    ),
    responses(
        (status = 204, description = "Revocation recorded, or already recorded by an earlier call"),
        (status = 400, description = "The body is not a well-formed bearer token of this realm, or its lifetime exceeds the retained revocation window", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token on the request itself", body = ErrorResponse),
        (status = 403, description = "Caller token belongs to another realm, or lacks WRITE on the token owner's realm admin path", body = ErrorResponse),
        (status = 503, description = "No eligible realm peer accepted the forwarded revocation, or the revocation set is at capacity; retryable, the response carries Retry-After", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn revoke_token(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Json(request): Json<RevokeTokenRequest>,
) -> ServerResult<StatusCode> {
    let ctx = state.get_ctx();
    let user_origin = user_origin(&state).await?;
    // Trusted bearers may revoke only their own subject unless they are realm admins.
    let claims = claims_for_revocation(&state, &request.token)
        .await
        .map_err(|_| ServerError::BadRequest)?;
    // The entry outlives the token by the time a job it admitted may still read.
    let expires_at = aruna_core::auth::token_revocation_expiry(claims.exp);
    let now = unix_timestamp_secs();
    if !valid_revocation_expiry(expires_at, now) {
        return Err(ServerError::BadRequest);
    }
    let subject: AuthContext = claims.try_into().map_err(|_| ServerError::BadRequest)?;
    if subject.realm_id != state.get_realm_id() {
        return Err(ServerError::BadRequest);
    }
    // A path-restricted (delegated) token stays confined: it may retire itself,
    // but revoking the subject's other sessions needs administrative authority.
    let self_service = auth.user_id == subject.user_id
        && (auth.path_restrictions.is_none()
            || revokes_self(bearer_token.as_ref(), &request.token));
    if !self_service && !user_origin {
        ensure_permission(
            &state,
            &auth,
            format!("/{}/admin/u/{}", auth.realm_id, subject.user_id),
            Permission::WRITE,
        )
        .await?;
    }

    if user_origin {
        let caller_token = bearer_token.as_ref().ok_or(ServerError::Unauthorized)?;
        let auth_token = forwarded_bearer(Some(caller_token.as_str()))
            .map_err(ServerError::from)?
            .ok_or(ServerError::Unauthorized)?;
        drive(
            ForwardRevokeOperation::new(
                state.get_realm_id(),
                ctx.node_and_realm().map(|(node_id, _)| node_id),
                auth_token,
                request.token.clone(),
                ulid::Ulid::generate(),
            ),
            &ctx,
        )
        .await
        .map_err(MetadataApiError::from)
        .map_err(ServerError::from)?;
        return Ok(StatusCode::NO_CONTENT);
    }

    drive(
        RevokeTokenOperation::new(RevokeTokenConfig {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: auth.user_id,
                realm_id: auth.realm_id,
            },
            token_hash: bearer_token_hash(&request.token),
            expires_at,
            token_owner: subject.user_id,
            admission: if self_service {
                RevokeTokenAdmission::SelfService
            } else {
                RevokeTokenAdmission::Privileged
            },
            now,
        }),
        ctx.as_ref(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Whether the caller presented the very token it asks to revoke.
fn revokes_self(caller: Option<&ValidatedBearer>, token: &str) -> bool {
    caller.is_some_and(|caller| bearer_token_hash(caller.as_str()) == bearer_token_hash(token))
}

impl From<RevokeTokenError> for ServerError {
    fn from(error: RevokeTokenError) -> Self {
        match error {
            RevokeTokenError::CapacityReached => ServerError::ServiceUnavailableReason(
                "token_revocation_capacity_reached".to_string(),
            ),
            RevokeTokenError::InvalidTokenExpiry => ServerError::BadRequest,
            error => ServerError::InternalError(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::handle_token;
    use crate::error::TokenError;
    use aruna_core::keys::generate_signing_key;
    use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, PathRestriction};
    use aruna_core::structs::identity::realm::{RealmId, TokenRevocation};
    use aruna_core::user::id::UserId;
    use aruna_ops_identity::auth::create_token::{CreateTokenConfig, CreateTokenOperation};
    use aruna_ops_identity::document_repository::GetConfigOperation;
    use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
    use aruna_runner::driver::DriverContext;
    use aruna_runner::jobs::runtime::JobsRuntime;
    use aruna_storage::storage::memory::MemoryStorage;
    use axum::response::IntoResponse;
    use ed25519_dalek::SigningKey;
    use ulid::Ulid;

    #[test]
    fn capacity_maps_503() {
        let response = ServerError::from(RevokeTokenError::CapacityReached).into_response();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    async fn state_with_token() -> (tempfile::TempDir, Arc<ServerState>, RealmId, UserId, String) {
        let dir = tempfile::tempdir().unwrap();
        let storage = MemoryStorage::open();
        let ctx = Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let realm_signing_key: SigningKey = generate_signing_key();
        let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
        let node_id = iroh::SecretKey::generate().public();
        let user_id = UserId::local(Ulid::generate(), realm_id);
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: Actor {
                    node_id,
                    user_id: UserId::nil(realm_id),
                    realm_id,
                },
                realm_description: "Realm".to_string(),
                oidc_providers: Vec::new(),
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            }),
            &ctx,
        )
        .await
        .unwrap();
        let capabilities = NodeCapabilities::management_node(realm_signing_key).unwrap();
        let state = Arc::new(
            ServerState::new(
                ctx.clone(),
                realm_id,
                node_id,
                capabilities.clone(),
                false,
                None,
                JobsRuntime::new(),
            )
            .await,
        );
        let token = drive(
            CreateTokenOperation::new(CreateTokenConfig {
                time: chrono::Utc::now().timestamp() as u64,
                expiry: None,
                user_id,
                realm_id,
                node_capabilities: capabilities,

                session: None,
                restrictions: None,
            })
            .unwrap(),
            &ctx,
        )
        .await
        .unwrap()
        .expose()
        .to_string();
        (dir, state, realm_id, user_id, token)
    }

    fn caller(realm_id: RealmId, user_id: UserId) -> Option<AuthContext> {
        Some(AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        })
    }

    #[tokio::test]
    async fn unauthorized_cannot_revoke() {
        let (_dir, state, _realm, _user, token) = state_with_token().await;
        // `revoke_token` takes `RealmAuth`, so the refusal is the extractor's.
        let error = crate::auth::extract::<RealmAuth>(&state, None).await;
        assert_eq!(error.err(), Some(StatusCode::UNAUTHORIZED));
        assert!(handle_token(&state, &token).await.is_ok());
    }

    #[tokio::test]
    async fn revocation_is_idempotent() {
        let (_dir, state, realm_id, user_id, token) = state_with_token().await;
        for _ in 0..2 {
            let status = revoke_token(
                State(state.clone()),
                RealmAuth(caller(realm_id, user_id).expect("a signed-in caller")),
                Extension(None),
                Json(RevokeTokenRequest {
                    token: token.clone(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(status, StatusCode::NO_CONTENT);
        }
        assert!(matches!(
            handle_token(&state, &token).await,
            Err(TokenError::TokenBlacklisted)
        ));
    }

    #[tokio::test]
    async fn revocation_reaches_config() {
        // The route must record the revocation in the replicated realm config,
        // which is what carries it to the other nodes of the realm.
        let (_dir, state, realm_id, user_id, token) = state_with_token().await;
        revoke_token(
            State(state.clone()),
            RealmAuth(caller(realm_id, user_id).expect("a signed-in caller")),
            Extension(None),
            Json(RevokeTokenRequest {
                token: token.clone(),
            }),
        )
        .await
        .unwrap();

        let config = drive(GetConfigOperation::new(realm_id), state.get_ctx().as_ref())
            .await
            .unwrap();
        assert!(config.token_revoked(&bearer_token_hash(&token), unix_timestamp_secs()));
        // The entry stays while a job the token admitted may still read.
        let claims = claims_for_revocation(&state, &token).await.unwrap();
        let entry = (config.revoked_tokens.iter())
            .find(|entry| entry.token_hash == bearer_token_hash(&token))
            .unwrap();
        let lasting = aruna_core::auth::token_revocation_expiry(claims.exp);
        assert_eq!(entry.expires_at, lasting);
    }

    #[tokio::test]
    async fn replicated_revocation_rejects() {
        // A revocation that only arrived through the replicated realm config
        // must deny the token here and after a restart that rebuilds state.
        let (_dir, state, realm_id, _user, token) = state_with_token().await;
        assert!(handle_token(&state, &token).await.is_ok());

        let ctx = state.get_ctx();
        let mut config = drive(GetConfigOperation::new(realm_id), ctx.as_ref())
            .await
            .unwrap();
        config.revoked_tokens.push(TokenRevocation {
            token_hash: bearer_token_hash(&token),
            expires_at: unix_timestamp_secs() + 600,
        });
        write_realm_config(ctx.as_ref(), realm_id, &config).await;

        assert!(matches!(
            handle_token(&state, &token).await,
            Err(TokenError::TokenBlacklisted)
        ));

        let restarted = ServerState::new(
            ctx.clone(),
            realm_id,
            state.get_node_id(),
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await;
        assert!(matches!(
            handle_token(&restarted, &token).await,
            Err(TokenError::TokenBlacklisted)
        ));
    }

    async fn write_realm_config(
        ctx: &DriverContext,
        realm_id: RealmId,
        config: &aruna_core::structs::identity::realm::RealmConfigDocument,
    ) {
        let target = aruna_core::document::DocumentTarget::RealmConfig { realm_id };
        store_bytes(
            ctx,
            target.storage_keyspace(),
            target.storage_key().to_vec(),
            postcard::to_allocvec(config).unwrap(),
        )
        .await;
    }

    /// Assigns every realm role, including `realm_admin`, to one user.
    async fn grant_realm_admin(ctx: &DriverContext, realm_id: RealmId, user_id: UserId) {
        let mut auth_doc =
            aruna_core::structs::identity::realm::RealmAuthorizationDocument::default_realm_doc(
                realm_id,
            );
        for role in auth_doc.roles.values_mut() {
            role.assigned_users.insert(user_id);
        }
        store_bytes(
            ctx,
            aruna_core::keyspaces::AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            postcard::to_allocvec(&auth_doc).unwrap(),
        )
        .await;
    }

    async fn store_bytes(ctx: &DriverContext, key_space: &str, key: Vec<u8>, value: Vec<u8>) {
        match ctx
            .storage_handle
            .send_storage_effect(aruna_core::effects::StorageEffect::Write {
                key_space: key_space.to_string(),
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await
        {
            aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::WriteResult {
                ..
            }) => {}
            other => panic!("unexpected write result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn stranger_cannot_revoke() {
        // A realm user who neither owns the token nor holds the realm admin
        // write must not be able to invalidate someone else's session.
        let (_dir, state, realm_id, _user, token) = state_with_token().await;
        let stranger = UserId::local(Ulid::generate(), realm_id);
        let error = revoke_token(
            State(state.clone()),
            RealmAuth(caller(realm_id, stranger).expect("a signed-in caller")),
            Extension(None),
            Json(RevokeTokenRequest {
                token: token.clone(),
            }),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, ServerError::Forbidden));
        assert!(handle_token(&state, &token).await.is_ok());
        let config = drive(GetConfigOperation::new(realm_id), state.get_ctx().as_ref())
            .await
            .unwrap();
        assert!(config.revoked_tokens.is_empty());
    }

    #[tokio::test]
    async fn delegate_cannot_revoke() {
        // A path-restricted delegation of a user must not retire that user's
        // unrestricted sessions, which its confinement does not cover.
        let (_dir, state, realm_id, user_id, token) = state_with_token().await;
        let delegate = AuthContext {
            user_id,
            realm_id,
            path_restrictions: Some(vec![PathRestriction {
                pattern: format!("/{realm_id}/g/**"),
                permission: Permission::READ,
            }]),
            session: None,
        };

        let error = revoke_token(
            State(state.clone()),
            RealmAuth(delegate),
            Extension(None),
            Json(RevokeTokenRequest {
                token: token.clone(),
            }),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, ServerError::Forbidden));
        assert!(handle_token(&state, &token).await.is_ok());
    }

    #[tokio::test]
    async fn admin_can_revoke() {
        // The realm admin gate that guards non-self user writes also permits
        // revoking another user's token.
        let (_dir, state, realm_id, _user, token) = state_with_token().await;
        let admin = UserId::local(Ulid::generate(), realm_id);
        grant_realm_admin(state.get_ctx().as_ref(), realm_id, admin).await;

        let status = revoke_token(
            State(state.clone()),
            RealmAuth(caller(realm_id, admin).expect("a signed-in caller")),
            Extension(None),
            Json(RevokeTokenRequest {
                token: token.clone(),
            }),
        )
        .await
        .unwrap();

        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(matches!(
            handle_token(&state, &token).await,
            Err(TokenError::TokenBlacklisted)
        ));
    }

    #[tokio::test]
    async fn foreign_token_rejected() {
        // A trusted foreign token must not enter this realm's revocation log.
        let (_dir, state, realm_id, _user, _token) = state_with_token().await;
        let foreign_signing_key = generate_signing_key();
        let foreign_realm_id = RealmId::from_bytes(foreign_signing_key.verifying_key().to_bytes());
        let foreign_user = UserId::local(Ulid::generate(), foreign_realm_id);
        let foreign_capabilities = NodeCapabilities::management_node(foreign_signing_key).unwrap();
        let foreign_token = drive(
            CreateTokenOperation::new(CreateTokenConfig {
                time: chrono::Utc::now().timestamp() as u64,
                expiry: None,
                user_id: foreign_user,
                realm_id: foreign_realm_id,
                node_capabilities: foreign_capabilities,

                session: None,
                restrictions: None,
            })
            .unwrap(),
            &state.get_ctx(),
        )
        .await
        .unwrap()
        .expose()
        .to_string();
        state.add_trusted_realm(foreign_realm_id).await;
        // Revocation lookups fail closed, so a trusted realm's token is only
        // usable here once that realm's replicated config is present.
        write_realm_config(
            state.get_ctx().as_ref(),
            foreign_realm_id,
            &aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
                foreign_realm_id,
                Vec::new(),
            ),
        )
        .await;

        let admin = UserId::local(Ulid::generate(), realm_id);
        grant_realm_admin(state.get_ctx().as_ref(), realm_id, admin).await;
        let error = revoke_token(
            State(state.clone()),
            RealmAuth(caller(realm_id, admin).expect("a signed-in caller")),
            Extension(None),
            Json(RevokeTokenRequest {
                token: foreign_token.clone(),
            }),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, ServerError::BadRequest));
        assert!(handle_token(&state, &foreign_token).await.is_ok());
        let config = drive(GetConfigOperation::new(realm_id), state.get_ctx().as_ref())
            .await
            .unwrap();
        assert!(config.revoked_tokens.is_empty());
    }

    #[tokio::test]
    async fn revocation_survives_restart() {
        let (_dir, state, realm_id, user_id, token) = state_with_token().await;
        revoke_token(
            State(state.clone()),
            RealmAuth(caller(realm_id, user_id).expect("a signed-in caller")),
            Extension(None),
            Json(RevokeTokenRequest {
                token: token.clone(),
            }),
        )
        .await
        .unwrap();

        // A fresh state over the same storage still denies the revoked token.
        let restarted = ServerState::new(
            state.get_ctx(),
            realm_id,
            state.get_node_id(),
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await;
        assert!(matches!(
            handle_token(&restarted, &token).await,
            Err(TokenError::TokenBlacklisted)
        ));
    }
}
