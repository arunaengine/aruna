//! Route that registers an OIDC subject as a realm user and claims the initial administrator.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::validate_oidc_provider;
use crate::auth::{OidcIdentity, bearer_token};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::{ClaimInitialOutcome, ServerState};
use aruna_clock::unix_timestamp_secs as now_timestamp;
use aruna_core::onboarding::{OnboardingPurpose, OnboardingSecret};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::email_hash;
use aruna_ops_identity::onboarding::consume_secret::{ConsumeSecretInput, ConsumeSecretOperation};
use aruna_ops_identity::onboarding::inspect_secret::{InspectSecretInput, InspectSecretOperation};
use aruna_ops_identity::users::oidc_user::{
    ResolveOidcError, ResolveOidcInput, ResolveOidcOperation,
};
use aruna_runner::driver::drive;
use aruna_wire::users::{RegisterUserRequest, RegisterUserResponse};
use axum::Json;
use axum::extract::State;
use http::{HeaderMap, StatusCode};
use std::sync::Arc;
use tracing::error;
use ulid::Ulid;

#[utoipa::path(
    post,
    path = "/access/users/register",
    tag = "access/users",
    summary = "Register the caller as a realm user",
    description = r#"Registers the subject of the presented OIDC token as a user of this realm.

**Authentication**: an OIDC bearer token from a configured issuer, not a realm bearer token. Any
holder of a valid one registers themselves; an onboarding secret in the body additionally claims the
initial realm administrator role.

**Behavior**
- Without an onboarding secret this is get or create: a subject that already has a user gets the
  existing one back unchanged, still with 201.
- An initial administrator secret is single-use. If the node has disabled claims or already
  recorded a claim, it returns 409 and preserves the secret. Otherwise it consumes the secret
  before attempting the claim. Only a successful claim returns 201 when a secret is supplied.
- The registered user is always the subject of the presented token, never a user id chosen by the
  caller, and the display name and initial `email` attribute come from the token (or, when
  `access_token` is supplied and claims are absent, from the provider's `userinfo_endpoint`).
- A management node resolves the subject and every other node relays the call to one, so a device
  never creates a user of its own. The user document reaches the other realm nodes through
  document sync, so it may not be visible elsewhere immediately.
- No access token is returned: exchange the same OIDC token at `GET /access/token`.
- When the subject is new and the provider marks the token's email verified, no account is created
  while an active account has the same verified email or the same public name. A name the
  account keeps private never matches. The answer is 409 with code `account_match` and never
  says which account. Nothing is stored meanwhile.
- The person then either signs in with the existing account and attaches this sign-in through
  `POST /access/users/me/subjects`, or repeats this call with `create_new: true`.
- A token without a verified email never gets this answer and registers directly."#,
    request_body(
        content = RegisterUserRequest,
        description = "Optional onboarding secret. Omit it, or send null, for ordinary self service registration; send the secret handed out by the node operator only to claim the initial realm administrator.",
        examples(
            (
                "SelfService" = (
                    summary = "Register the OIDC subject with no special role",
                    value = json!({
                        "onboarding_secret": null
                    })
                )
            ),
            (
                "CreateNew" = (
                    summary = "Create a new account although an existing one may match",
                    value = json!({
                        "onboarding_secret": null,
                        "create_new": true
                    })
                )
            ),
            (
                "InitialAdministrator" = (
                    summary = "Consume an onboarding secret and claim the realm administrator role",
                    value = json!({
                        "onboarding_secret": "<onboarding-secret-issued-by-the-node-operator>"
                    })
                )
            )
        )
    ),
    responses(
        (
            status = 201,
            description = "The user of this OIDC subject, newly created or already present from an earlier registration",
            body = RegisterUserResponse,
            example = json!({
                "id": "01JABCDEF0123456789ABCDEFG@YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA",
                "name": "Alice Example"
            })
        ),
        (status = 400, description = "Malformed request body", body = ErrorResponse),
        (status = 401, description = "Missing or invalid OIDC bearer token, or an onboarding secret that is unknown, expired, already claimed or issued for another realm", body = ErrorResponse),
        (status = 409, description = "An existing account matches the new sign-in (code `account_match`), the initial administrator has already been claimed, or this node cannot claim it", body = ErrorResponse),
        (status = 403, description = "The onboarding secret was issued for another purpose than the initial realm administrator, or the call carries a relay hop to a node that is not a management node", body = ErrorResponse),
        (status = 500, description = "Registration or the initial administrator claim failed. The onboarding secret may already have been consumed", body = ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = ErrorResponse),
        (status = 503, description = "Called on a node that is not a management node and no management node was reachable; code `no_management_node`", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub(super) async fn register_user(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    JsonBody(request): JsonBody<RegisterUserRequest>,
) -> ServerResult<(StatusCode, Json<RegisterUserResponse>)> {
    // Only a management node resolves subjects; a forged relay hop must not reach this point.
    if !state.is_management_node() {
        return Err(ServerError::Forbidden);
    }
    let token = bearer_token(&headers).ok_or(ServerError::Unauthorized)?;
    let (provider, mut oidc_identity) = validate_oidc_provider(&state, token).await?;
    if let Some(access_token) = request.access_token.as_deref()
        && let Ok(validator) = state.oidc_validator()
    {
        oidc_identity = validator
            .enrich_from_userinfo(&provider, oidc_identity, access_token)
            .await;
    }

    let user_id = UserId::local(Ulid::generate(), state.get_realm_id());
    let name = oidc_identity
        .display_name
        .clone()
        .or_else(|| oidc_identity.email.clone())
        .unwrap_or_else(|| user_id.to_string());

    let user = match request.onboarding_secret {
        Some(onboarding_secret) => {
            register_admin(&state, onboarding_secret, oidc_identity, user_id, name).await?
        }
        None => {
            let realm_id = state.get_realm_id();
            let email_hash = oidc_identity.verified_email.as_deref().map(email_hash);
            drive(
                ResolveOidcOperation::new(ResolveOidcInput {
                    actor: Actor {
                        node_id: state.get_node_id(),
                        user_id,
                        realm_id,
                    },
                    issuer: oidc_identity.issuer,
                    subject_id: oidc_identity.subject_id,
                    name,
                    user_id,
                    email_hash,
                    email: oidc_identity.email,
                    create_new: request.create_new,
                }),
                &state.get_ctx(),
            )
            .await
            .map_err(|err| match err {
                ResolveOidcError::MatchPending => {
                    ServerError::Refused(StatusCode::CONFLICT, "account_match", err.to_string())
                }
                other => ServerError::InternalError(other.into()),
            })?
        }
    };
    Ok((
        StatusCode::CREATED,
        Json(RegisterUserResponse {
            name: user.name,
            id: user.user_id.to_string(),
        }),
    ))
}

pub(super) async fn register_admin(
    state: &Arc<ServerState>,
    onboarding_secret: String,
    oidc_identity: OidcIdentity,
    user_id: UserId,
    name: String,
) -> Result<User, ServerError> {
    let onboarding_secret =
        OnboardingSecret::decode(&onboarding_secret).map_err(|_| ServerError::Unauthorized)?;
    if onboarding_secret.realm_id != state.get_realm_id() {
        return Err(ServerError::Unauthorized);
    }
    let secret_hash = onboarding_secret.secret_hash();
    let inspected = drive(
        InspectSecretOperation::new(InspectSecretInput {
            enrollment_id: onboarding_secret.enrollment_id,
            secret_hash: secret_hash.clone(),
            node_id: user_id.to_string(),
            now: now_timestamp(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    if inspected.purpose != OnboardingPurpose::InitialAdministrator {
        return Err(ServerError::Forbidden);
    }
    if let Some(outcome) = state.admin_claim_blocked() {
        claim_result(outcome)?;
    }

    drive(
        ConsumeSecretOperation::new(ConsumeSecretInput {
            enrollment_id: onboarding_secret.enrollment_id,
            secret_hash,
            node_id: user_id.to_string(),
            now: now_timestamp(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;

    let user = drive(
        ResolveOidcOperation::new(ResolveOidcInput {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id,
                realm_id: state.get_realm_id(),
            },
            issuer: oidc_identity.issuer,
            subject_id: oidc_identity.subject_id,
            name,
            user_id,
            // The claim keeps the verified address but never waits for an account match.
            email_hash: oidc_identity.verified_email.as_deref().map(email_hash),
            email: oidc_identity.email,
            create_new: true,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|err| ServerError::InternalError(err.into()))?;

    claim_initial_admin(state, user.user_id).await?;
    Ok(user)
}

fn claim_result(outcome: ClaimInitialOutcome) -> Result<(), ServerError> {
    match outcome {
        ClaimInitialOutcome::Claimed => Ok(()),
        ClaimInitialOutcome::AlreadyClaimed => Err(ServerError::Conflict(
            "initial realm administrator has already been claimed".into(),
        )),
        ClaimInitialOutcome::NotClaimable => Err(ServerError::Conflict(
            "this node cannot claim the initial realm administrator".into(),
        )),
    }
}

async fn claim_initial_admin(state: &Arc<ServerState>, user_id: UserId) -> Result<(), ServerError> {
    let auth_context = AuthContext {
        user_id,
        realm_id: state.get_realm_id(),
        path_restrictions: None,
        session: None,
    };
    let outcome = state
        .claim_initial_admin(&auth_context)
        .await
        .map_err(|error| {
            error!(error = %error, "Failed to claim initial realm admin after user registration");
            ServerError::InternalError(error.into())
        })?;
    claim_result(outcome)
}
