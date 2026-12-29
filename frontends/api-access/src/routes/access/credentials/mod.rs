//! Routes for listing, creating, and revoking S3 credentials, plus the session subroutes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::TokenAuth;
use crate::auth::UnrestrictedAuth;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::routes::inventory::InventoryQuery;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::errors::{AuthorizationError, StorageError};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission, SessionRef};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::storage::blob::{UserAccess, group_permission_path, never_expiry};
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::access::create::{CreateUserConfig, CreateUserError, CreateUserOperation};
use aruna_ops_data::s3::access::get::{GetAccessError, GetAccessOperation};
use aruna_ops_data::s3::access::list::{ListUserInput, ListUserOperation};
use aruna_ops_data::s3::access::revoke::{RevokeUserError, RevokeUserOperation};
use aruna_ops_identity::abe::{KeyAction, KeyResult};
use aruna_ops_identity::auth::bearer_token::UserCutoffOperation;
use aruna_runner::driver::{drive, drive_retry};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};
use std::{str::FromStr, sync::Arc};
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

mod sessions;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(list_s3_credentials, create_s3_credentials))
        .routes(routes!(revoke_s3_credentials))
        .merge(sessions::router())
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = CreateS3PathRestriction)]
pub struct CreatePathRestriction {
    pub pattern: String,
    pub permission: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = CreateS3CredentialsRequest)]
pub struct CreateS3Request {
    pub group_id: String,
    /// Lifetime in seconds, at least 60; without it the credential lasts until it is revoked. A
    /// path-restricted token's credential ends no later than that token.
    pub expires_in_seconds: Option<u64>,
    pub path_restrictions: Option<Vec<CreatePathRestriction>>,
    /// Encrypted buckets on this node the credential may read while they are locked.
    #[serde(default)]
    pub encrypted_buckets: Option<Vec<String>>,
    /// Padded base64 of the 32-byte X25519 public key of the client's token; required with
    /// `encrypted_buckets`.
    #[serde(default)]
    pub token_public_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = CreateS3CredentialsResponse)]
pub struct CreateS3Response {
    pub access_key_id: String,
    pub access_secret: String,
    /// Open key requests of the token, for key holders to issue; empty when none are open.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key_requests: Vec<String>,
}

/// Most encrypted buckets one token credential may name.
const MAX_TOKEN_BUCKETS: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = S3PathRestrictionResponse)]
pub struct S3RestrictionResponse {
    pub pattern: String,
    pub permission: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CredentialStatusResponse {
    Active,
    Expired,
    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = S3CredentialSummaryResponse)]
pub struct S3CredentialResponse {
    pub access_key_id: String,
    pub group_id: String,
    /// When the credential expires; `null` when it lasts until it is revoked.
    pub expires_at: Option<String>,
    pub revoked_at: Option<String>,
    pub issued_by: String,
    pub path_restrictions: Vec<S3RestrictionResponse>,
    pub status: CredentialStatusResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = ListS3CredentialsResponse)]
pub struct ListS3Response {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub credentials: Vec<S3CredentialResponse>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DelegationScope {
    root: String,
    recursive: bool,
    /// The pattern named the node as `*`; `root` holds this node, the pattern every node.
    any_node: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedRestriction {
    scope: DelegationScope,
    permission: Permission,
}

impl DelegationScope {
    fn exact(root: String) -> Self {
        Self {
            root,
            recursive: false,
            any_node: false,
        }
    }

    fn descendants(root: String) -> Self {
        Self {
            root,
            recursive: true,
            any_node: false,
        }
    }

    /// Parses a pattern, reading a `*` node segment of a group data path as `node`.
    fn parse_supported(pattern: &str, node: &str) -> Option<Self> {
        let mut segments: Vec<&str> = pattern.split('/').collect();
        let any_node = matches!(segments.as_slice(), ["", _, "g", _, "data", "*", ..]);
        if any_node {
            segments[5] = node;
        }
        let pattern = &segments.join("/");
        Self::parse_literal(pattern).map(|scope| Self { any_node, ..scope })
    }

    fn parse_literal(pattern: &str) -> Option<Self> {
        if !pattern.starts_with('/')
            || pattern
                .chars()
                .any(|ch| matches!(ch, '?' | '[' | ']' | '{' | '}'))
        {
            return None;
        }

        if let Some(root) = pattern.strip_suffix("/**") {
            if root.is_empty() || root.contains('*') {
                return None;
            }
            return Some(Self::descendants(root.to_string()));
        }

        if pattern.contains('*') {
            return None;
        }

        Some(Self::exact(pattern.to_string()))
    }

    fn is_within(&self, root: &str) -> bool {
        path_within(&self.root, root)
    }

    /// Whether every path of `other` lies in this scope.
    fn contains(&self, other: &Self) -> bool {
        if other.any_node && !self.any_node {
            return false;
        }
        if self.recursive {
            path_within(&other.root, &self.root)
        } else {
            !other.recursive && other.root == self.root
        }
    }

    fn intersect_group_root(&self, group_root: &str) -> Option<Self> {
        if path_within(&self.root, group_root) {
            return Some(self.clone());
        }

        if self.recursive && path_within(group_root, &self.root) {
            Some(Self::descendants(group_root.to_string()))
        } else {
            None
        }
    }

    fn authorization_probe_path(&self) -> String {
        if !self.recursive {
            return self.root.clone();
        }

        if self.root == "/" {
            "/.aruna-delegation-probe".to_string()
        } else {
            format!("{}/.aruna-delegation-probe", self.root)
        }
    }

    fn to_pattern(&self) -> String {
        let mut segments: Vec<&str> = self.root.split('/').collect();
        if let Some(node) = segments.get_mut(5).filter(|_| self.any_node) {
            *node = "*";
        }
        let root = segments.join("/");
        if self.recursive {
            format!("{root}/**")
        } else {
            root
        }
    }
}

impl NormalizedRestriction {
    fn to_path_restriction(&self) -> PathRestriction {
        PathRestriction {
            pattern: self.scope.to_pattern(),
            permission: self.permission.clone(),
        }
    }
}

fn parse_normalized_restriction(
    pattern: &str,
    permission: Permission,
    node: &str,
) -> Option<NormalizedRestriction> {
    DelegationScope::parse_supported(pattern, node)
        .map(|scope| NormalizedRestriction { scope, permission })
}

pub(crate) fn serialize_restrictions(
    restrictions: &[NormalizedRestriction],
) -> Vec<PathRestriction> {
    restrictions
        .iter()
        .map(NormalizedRestriction::to_path_restriction)
        .collect()
}

#[utoipa::path(
    get,
    path = "/access/credentials",
    tag = "access/credentials",
    summary = "List the caller's S3 credentials",
    description = r#"Lists the caller's own S3 credentials held by the node serving the request.

**Authentication**: realm bearer token without path restrictions.

**Behavior**
- The response only ever contains credentials issued to the calling user, and never a secret access
  key.
- Only credentials held by the serving node are listed, so a credential issued on another node of
  the realm does not appear here.
- `status` is derived from the timestamps as `active`, `expired` or `revoked`.
- `expires_at` is `null` for a credential that lasts until it is revoked.

**Limits**
- Credentials are ordered by access key id. The filter matches access key id and group id."#,
    params(InventoryQuery),
    responses(
        (
            status = 200,
            description = "The caller's credentials held by this node, with every secret access key omitted",
            body = ListS3Response,
            example = json!({
                "credentials": [
                    {
                        "access_key_id": "01JAKEY0123456789ABCDEFGHJ",
                        "group_id": "01JGRP00123456789ABCDEFGHJ",
                        "expires_at": "2027-04-09T14:23:11Z",
                        "revoked_at": null,
                        "issued_by": "1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978",
                        "path_restrictions": [
                            {
                                "pattern": "/YXJ1bmEtZXhhbXBsZS1yZWFsbS0wMDAwMDAwMDAwMDA/g/01JGRP00123456789ABCDEFGHJ/data/1f2e3d4c5b6a79880f1e2d3c4b5a69780f1e2d3c4b5a69780f1e2d3c4b5a6978/shared/**",
                                "permission": "Read"
                            }
                        ],
                        "status": "active"
                    }
                ]
            })
        ),
        (status = 403, description = "Token belongs to another realm, or is path-restricted", body = ErrorResponse),
        (status = 400, description = "Invalid page cursor or limit", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_s3_credentials(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Query(page): Query<InventoryQuery>,
) -> ServerResult<(StatusCode, Json<ListS3Response>)> {
    let mut credentials = drive(
        ListUserOperation::new(ListUserInput {
            user_identity: auth.user_id,
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;

    credentials.retain(|row| page.matches(&[&row.access_key, &row.group_id.to_string()]));
    let next_cursor = page.page(&mut credentials, |row| row.access_key.clone())?;
    Ok((
        StatusCode::OK,
        Json(ListS3Response {
            next_cursor,
            credentials: credentials.into_iter().map(map_redacted_access).collect(),
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/access/credentials",
    tag = "access/credentials",
    summary = "Create an S3 credential for a group",
    description = r#"Issues an S3 access key and a one-time secret bound to a group, for the calling user.

**Authentication**: realm bearer token with READ or WRITE on the group's data path, or on a part of
it. A path-restricted token may be used: the credential inherits the caller's restrictions narrowed
to the group data root and can never widen them.

**Behavior**
- The credential is always issued to the calling user, so no caller can mint one for somebody else.
- The key opens in its group what the user's rights and its own restrictions allow. A link or a
  bucket replication made with it can also reach the buckets of other groups in which the user has
  the rights. A path-restricted key cannot.
- The secret access key is returned in this response only: it is stored encrypted, later listings show
  only the access key id, and a lost secret means creating a new credential.
- The credential is stored on the node that served the request and is accepted by that node's S3
  endpoint.
- Without `expires_in_seconds` the credential does not expire. It ends when it is revoked here or
  at the group token routes, or when its owner is deactivated or cut off; the node then deletes
  it. Its lifetime does not depend on the issuing session, except that a credential created
  through a path-restricted token ends no later than that token.
- `encrypted_buckets` names encrypted buckets on this node, with `token_public_key`. The token is an
  X25519 private key the client generates and keeps; the node stores only its public key. After
  the credential commits, the node opens key requests for the token over the caller's read scopes
  in each bucket, narrowed by the path restrictions. An unlocked or node managed bucket issues
  them at once; otherwise `key_requests` lists them for a key holder to issue, as for members.
  A token key opens only these scopes, never the bucket key.
- S3 clients send the lowercase hex of the token as `aws_session_token` in the signed
  `x-amz-security-token` header, and then read these scopes while the bucket is locked. Token
  credentials do not work in presigned URLs. Revoking the credential deletes its key requests
  and grants.

**Limits**
- The optional lifetime is at least 60 seconds and has no upper bound.
- `encrypted_buckets` names at most 64 buckets.
- A restriction pattern is relative to the group data root or an absolute path inside it, may name
  an exact path or a subtree with a trailing `/**`, and takes `READ`, `WRITE` or `DENY` case
  insensitively; at most 50 restrictions are accepted. An absolute pattern may name the node as
  `*` (`/<realm>/g/<group>/data/*/<bucket>/**`), so the credential applies on every node, also to
  requests forwarded within a distributed bucket.
- A user holds at most 16 active credentials on this node; one without an expiry counts until it
  is revoked.
- A cutoff stays in the realm's revocation set for 366 days, and each node deletes the credentials
  it ends within that time. A node offline for all of it keeps accepting such a credential once its
  owner is active again, until the credential is revoked."#,
    request_body(
        content = CreateS3Request,
        description = "Group the credential is bound to, an optional lifetime in seconds, and optional path restrictions",
        example = json!({
            "group_id": "01JGRP00123456789ABCDEFGHJ",
            "expires_in_seconds": 86400,
            "path_restrictions": [
                {
                    "pattern": "shared/**",
                    "permission": "READ"
                }
            ],
            "encrypted_buckets": ["research-raw"],
            "token_public_key": "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
        })
    ),
    responses(
        (
            status = 201,
            description = "Credential created; `access_secret` is the plaintext secret access key, shown only here, and `key_requests` the token's open key requests",
            body = CreateS3Response,
            example = json!({
                "access_key_id": "01JAKEY0123456789ABCDEFGHJ",
                "access_secret": "<one-time-secret-shown-only-in-this-response>",
                "key_requests": ["01JREQ00123456789ABCDEFGHJ"]
            })
        ),
        (
            status = 400,
            description = "Malformed body, the group id is not a ULID, the lifetime is below 60 seconds or a path-restricted bearer token ends within 60 seconds, a restriction is malformed, exceeds the count limit or leaves no read or write scope, too many encrypted buckets are named, `token_public_key` is missing or malformed, `bucket_not_encrypted` when a named bucket does not encrypt, or `bucket_outside_group` when it belongs to another group",
            body = ErrorResponse,
            example = json!({"error": "bucket research-raw is not encrypted", "code": "bucket_not_encrypted"})
        ),
        (
            status = 403,
            description = "Token belongs to another realm, the caller may read no part of the group data path, or a restriction reaches outside the group root or the caller's own grant",
            body = ErrorResponse
        ),
        (status = 404, description = "A named encrypted bucket does not exist on this node", body = ErrorResponse),
        (status = 409, description = "The caller already holds 16 active credentials", body = ErrorResponse),
        (status = 413, description = "`encryption_limit` when a named bucket already holds the caller's 64 key grants; the new credential is revoked", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_s3_credentials(
    State(state): State<Arc<ServerState>>,
    TokenAuth(auth): TokenAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    JsonBody(request): JsonBody<CreateS3Request>,
) -> ServerResult<(StatusCode, Json<CreateS3Response>)> {
    let bearer = bearer.ok_or(ServerError::Unauthorized)?;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();

    if auth.realm_id != realm_id {
        return Err(ServerError::Forbidden);
    }

    let user_identity = auth.user_id;
    let group_id = Ulid::from_str(&request.group_id).map_err(|_| ServerError::BadRequest)?;
    if request
        .path_restrictions
        .as_ref()
        .is_some_and(|restrictions| {
            restrictions.len() > aruna_core::permission_path::MAX_TOKEN_RESTRICTIONS
        })
    {
        return Err(ServerError::BadRequest);
    }
    let group_root = group_permission_path(state.get_realm_id(), group_id, state.get_node_id());
    let path_restrictions = build_credential_restrictions(
        &auth,
        &state,
        &group_root,
        request.path_restrictions.clone(),
    )
    .await?;
    authorize_credential_issuance(&auth, &state, group_id, path_restrictions.as_deref()).await?;
    crate::features::require(&state, Feature::S3Keys, Some(group_id)).await?;
    let path_restrictions = path_restrictions.as_deref().map(serialize_restrictions);
    if let Some(restrictions) = path_restrictions.as_deref()
        && aruna_core::permission_path::validate_restriction_limits(restrictions).is_err()
    {
        return Err(ServerError::BadRequest);
    }
    // A path-restricted token mints credentials that end with it; an unrestricted one does not.
    let cap = auth
        .path_restrictions
        .is_some()
        .then(|| bearer.expires_at_secs());
    let expiry = credential_expiry(SystemTime::now(), request.expires_in_seconds, cap)?;
    let buckets: BTreeSet<String> = request
        .encrypted_buckets
        .unwrap_or_default()
        .into_iter()
        .collect();
    if buckets.len() > MAX_TOKEN_BUCKETS {
        return Err(ServerError::BadRequest);
    }
    let token_key = match (buckets.is_empty(), request.token_public_key) {
        (true, _) => None,
        (false, None) => return Err(ServerError::BadRequest),
        (false, Some(key)) => {
            let mut public = [0u8; 32];
            match STANDARD.decode_slice(key.as_bytes(), &mut public) {
                Ok(32) if key.len() == 44 => Some(public),
                _ => return Err(ServerError::BadRequest),
            }
        }
    };
    let mut operation = CreateUserOperation::new_with_key(
        CreateUserConfig {
            user_identity,
            group_id,
            expiry,
            path_restrictions,
            issued_by: *node_id.as_bytes(),
            session: auth.session.as_ref().map(SessionRef::id_and_kind),
        },
        mint_key(&state, &user_identity).await?,
        state.credential_encryption_key().clone(),
    );
    if !buckets.is_empty() {
        let buckets = buckets.iter().cloned().collect();
        operation = operation.with_tokens(buckets, (realm_id, node_id), unix_timestamp_millis());
    }
    // Runs and other keys of the person write the same rows, so a lost commit runs again.
    let created = drive_retry(|| operation.clone(), &state.get_ctx(), &retry_seed()).await;
    let (access_key_id, access_secret, access) = match created {
        Ok(created) => created,
        Err(CreateUserError::LimitReached) => {
            return Err(ServerError::Conflict(
                "active credential limit reached".to_string(),
            ));
        }
        Err(error) => return Err(token_refusal(error)),
    };
    // A bucket that gets neither a grant nor an open request revokes the new credential.
    let mut key_requests = Vec::new();
    if let Some(public_key) = token_key {
        for bucket in buckets {
            let action = KeyAction::Token {
                access_key: access_key_id.clone(),
                public_key,
                restrictions: access.path_restrictions.clone(),
            };
            let ctx = state.get_ctx();
            match crate::routes::storage::abe::drive_key(
                bucket,
                auth.clone(),
                node_id,
                action,
                &ctx,
            )
            .await
            {
                Ok(KeyResult::Opened(ids)) => key_requests.extend(ids.iter().map(Ulid::to_string)),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(event = "abe.token_keys.failed", error = %error);
                    let revoke = RevokeUserOperation::new(access_key_id.clone());
                    if let Err(failed) = drive(revoke, &state.get_ctx()).await {
                        tracing::warn!(event = "abe.token_revoke.failed", error = %failed);
                    }
                    return Err(crate::routes::storage::abe::key_error(error));
                }
            }
        }
    }
    Ok((
        StatusCode::CREATED,
        Json(CreateS3Response {
            access_key_id,
            access_secret: access_secret.expose().to_string(),
            key_requests,
        }),
    ))
}

/// The REST answer to a failed credential creation; token failures carry their own codes.
pub(crate) fn token_refusal(error: CreateUserError) -> ServerError {
    let message = error.to_string();
    match error {
        CreateUserError::StorageError(StorageError::TransactionConflict) => {
            ServerError::Conflict("other keys change at the same time; retry".to_string())
        }
        CreateUserError::NoSuchBucket(_) => ServerError::NotFound,
        CreateUserError::NotEncrypted(_) => {
            ServerError::Refused(StatusCode::BAD_REQUEST, "bucket_not_encrypted", message)
        }
        CreateUserError::OtherGroup(_) => {
            ServerError::Refused(StatusCode::BAD_REQUEST, "bucket_outside_group", message)
        }
        _ => ServerError::InternalError(message.into()),
    }
}

#[utoipa::path(
    delete,
    path = "/access/credentials/{access_key_id}",
    tag = "access/credentials",
    summary = "Revoke an S3 credential",
    description = r#"Revokes an S3 credential held by the node serving the request.

**Authentication**: realm bearer token without path restrictions. Revoking one's own credential is
self-service; revoking another user's needs WRITE on that user's realm administration path, so
WRITE on the group the credential is bound to is deliberately not enough.

**Behavior**
- Only credentials held by the node that serves the request can be revoked here.
- Revoking deletes the credential record, its owner index entry and its token key requests and
  grants. It no longer appears in the owner's listing, and the node refuses the key for new S3 requests."#,
    params(("access_key_id" = String, Path, description = "Access key id of the credential to revoke, as returned when it was created or listed")),
    responses(
        (status = 204, description = "Credential revoked"),
        (status = 403, description = "Token belongs to another realm, is path-restricted, or lacks WRITE on the owning user's administration path", body = ErrorResponse),
        (status = 404, description = "This node holds no credential with that access key id", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn revoke_s3_credentials(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(access_key_id): Path<String>,
) -> ServerResult<StatusCode> {
    let credential = match drive(
        GetAccessOperation::new(access_key_id.clone()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(credential) => credential,
        Err(GetAccessError::NotFound) => return Err(ServerError::NotFound),
        Err(err) => return Err(ServerError::InternalError(err.into())),
    };

    // Group write cannot revoke another member's credential without user administration.
    if credential.user_identity != auth.user_id {
        crate::auth::ensure_permission(
            &state,
            &auth,
            format!(
                "/{}/admin/u/{}",
                state.get_realm_id(),
                credential.user_identity
            ),
            Permission::WRITE,
        )
        .await?;
    }

    let revoke = || RevokeUserOperation::new(access_key_id.clone());
    match drive_retry(revoke, &state.get_ctx(), &retry_seed()).await {
        Ok(_) => {
            let group = Some(credential.group_id);
            crate::routes::storage::abe::records::epoch_due(&state, &auth, group).await;
            Ok(StatusCode::NO_CONTENT)
        }
        Err(RevokeUserError::NotFound) => Err(ServerError::NotFound),
        Err(err) => Err(ServerError::InternalError(err.into())),
    }
}

/// A new key id, dated at the owner's cutoff while a lifted ban leaves that ahead, as sign-ins are.
pub(crate) async fn mint_key(state: &ServerState, owner: &UserId) -> ServerResult<String> {
    let read = UserCutoffOperation::new(state.get_realm_id(), owner);
    let cutoff = drive(read, &state.get_ctx()).await;
    let cutoff = cutoff.map_err(|error| ServerError::InternalError(error.into()))?;
    let issued_ms = unix_timestamp_millis().max(cutoff.unwrap_or(0).saturating_mul(1000));
    Ok(Ulid::from_parts(issued_ms, Ulid::generate().random()).to_string())
}

/// Spreads the attempts of writes that lost to each other.
pub(crate) fn retry_seed() -> [u8; 16] {
    Ulid::generate().to_bytes()
}

fn map_redacted_access(access: UserAccess) -> S3CredentialResponse {
    let now = SystemTime::now();
    let status = credential_status(&access, now);
    let expires_at = access
        .has_expiry()
        .then(|| format_system_time(access.expiry));
    let revoked_at = access.revoked_at.map(format_system_time);
    S3CredentialResponse {
        access_key_id: access.access_key,
        group_id: access.group_id.to_string(),
        expires_at,
        revoked_at,
        issued_by: format_node_id(access.issued_by),
        path_restrictions: access
            .path_restrictions
            .unwrap_or_default()
            .into_iter()
            .map(|restriction| S3RestrictionResponse {
                pattern: restriction.pattern,
                permission: restriction.permission.to_string(),
            })
            .collect(),
        status,
    }
}

fn credential_status(access: &UserAccess, now: SystemTime) -> CredentialStatusResponse {
    if access.is_revoked() {
        CredentialStatusResponse::Revoked
    } else if access.is_expired(now) {
        CredentialStatusResponse::Expired
    } else {
        CredentialStatusResponse::Active
    }
}

fn format_system_time(value: SystemTime) -> String {
    DateTime::<Utc>::from(value).to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn format_node_id(bytes: [u8; 32]) -> String {
    aruna_core::id::NodeId::from_bytes(&bytes)
        .map(|node_id| node_id.to_string())
        .unwrap_or_else(|_| bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// The requested end, no later than the unix second `cap`; without a request the credential never
/// expires.
pub(crate) fn credential_expiry(
    now: SystemTime,
    expires_in_seconds: Option<u64>,
    cap: Option<u64>,
) -> ServerResult<SystemTime> {
    const MIN_TTL: u64 = 60;

    let never = never_expiry();
    let requested = match expires_in_seconds {
        Some(ttl) if ttl < MIN_TTL => return Err(ServerError::BadRequest),
        Some(ttl) => now
            .checked_add(Duration::from_secs(ttl))
            .map_or(never, |end| end.min(never)),
        None => never,
    };
    let expiry = cap
        .and_then(|cap| SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(cap)))
        .map_or(requested, |cap_end| requested.min(cap_end));
    if expiry < now + Duration::from_secs(MIN_TTL) {
        return Err(ServerError::BadRequest);
    }
    Ok(expiry)
}

/// Narrows the caller's restrictions to `root` and the requested scopes; never widens them.
pub(crate) async fn build_credential_restrictions(
    auth: &AuthContext,
    state: &ServerState,
    root: &str,
    requested_restrictions: Option<Vec<CreatePathRestriction>>,
) -> ServerResult<Option<Vec<NormalizedRestriction>>> {
    let node = state.get_node_id().to_string();
    let auth_restrictions = normalize_auth_restrictions(auth, root, &node)?;
    let requested_restrictions =
        normalize_requested_restrictions(requested_restrictions, root, &node)?;
    if let (Some(parent), Some(requested)) = (&auth_restrictions, &requested_restrictions)
        && !contained(parent, requested)
    {
        return Err(ServerError::Forbidden);
    }

    validate_requested_restrictions(auth, state, requested_restrictions.as_deref()).await?;

    let effective = merge_effective_restrictions(
        auth_restrictions.as_deref(),
        requested_restrictions.as_deref(),
    );
    if requested_restrictions.is_some()
        && effective.as_deref().is_some_and(|restrictions| {
            restrictions
                .iter()
                .all(|restriction| restriction.permission == Permission::DENY)
        })
    {
        return Err(ServerError::BadRequestReason(
            "path restrictions need at least one read or write scope".to_string(),
        ));
    }

    Ok(effective)
}

fn normalize_auth_restrictions(
    auth: &AuthContext,
    group_root: &str,
    node: &str,
) -> ServerResult<Option<Vec<NormalizedRestriction>>> {
    let Some(restrictions) = auth.path_restrictions.as_ref() else {
        return Ok(None);
    };

    // Any-node allows reach other nodes, so denies there are kept up to the group data root.
    let data_root = match group_root.split('/').collect::<Vec<_>>().as_slice() {
        ["", _, "g", _, "data", _] => group_root
            .rsplit_once('/')
            .map_or(group_root, |(root, _)| root),
        _ => group_root,
    };
    let mut normalized = Vec::new();
    for restriction in restrictions {
        let root = if restriction.permission == Permission::DENY {
            data_root
        } else {
            group_root
        };
        if let Some(restriction) =
            parse_normalized_restriction(&restriction.pattern, restriction.permission.clone(), node)
        {
            if let Some(scope) = restriction.scope.intersect_group_root(root) {
                normalized.push(NormalizedRestriction {
                    scope,
                    permission: restriction.permission,
                });
            }
            continue;
        }

        if pattern_reaches_group(&restriction.pattern, root) {
            return Err(ServerError::Forbidden);
        }
    }

    Ok(Some(normalized))
}

fn normalize_requested_restrictions(
    requested_restrictions: Option<Vec<CreatePathRestriction>>,
    group_root: &str,
    node: &str,
) -> ServerResult<Option<Vec<NormalizedRestriction>>> {
    let Some(requested_restrictions) = requested_restrictions else {
        return Ok(None);
    };

    let mut normalized = Vec::with_capacity(requested_restrictions.len());
    for restriction in requested_restrictions {
        let permission = parse_permission(&restriction.permission)?;
        let pattern = if restriction.pattern.starts_with('/') {
            restriction.pattern
        } else if restriction.pattern.is_empty() {
            group_root.to_string()
        } else {
            format!(
                "{group_root}/{}",
                restriction.pattern.trim_start_matches('/')
            )
        };
        let Some(restriction) = parse_normalized_restriction(&pattern, permission, node) else {
            return Err(ServerError::BadRequestReason(format!(
                "restriction {pattern} must be an exact path or end in /**; `*` may only name \
                 the node of a group data path"
            )));
        };

        if !restriction.scope.is_within(group_root) {
            return Err(ServerError::Forbidden);
        }

        normalized.push(restriction);
    }

    Ok(Some(normalized))
}

async fn validate_requested_restrictions(
    auth: &AuthContext,
    state: &ServerState,
    requested_restrictions: Option<&[NormalizedRestriction]>,
) -> ServerResult<()> {
    let Some(requested_restrictions) = requested_restrictions else {
        return Ok(());
    };

    for restriction in requested_restrictions {
        if restriction.permission == Permission::DENY {
            continue;
        }

        crate::auth::ensure_permission(
            state,
            auth,
            restriction.scope.authorization_probe_path(),
            restriction.permission.clone(),
        )
        .await?;
    }

    Ok(())
}

/// Requested allows replace the inherited ones, so each must lie inside one of them; a point
/// permission check cannot show that a whole subtree is covered.
fn contained(parent: &[NormalizedRestriction], requested: &[NormalizedRestriction]) -> bool {
    requested
        .iter()
        .filter(|scope| scope.permission != Permission::DENY)
        .all(|scope| {
            parent.iter().any(|allowed| {
                let permitted = match allowed.permission {
                    Permission::WRITE => true,
                    Permission::READ => scope.permission == Permission::READ,
                    Permission::DENY => false,
                };
                permitted && allowed.scope.contains(&scope.scope)
            })
        })
}

fn merge_effective_restrictions(
    auth_restrictions: Option<&[NormalizedRestriction]>,
    requested_restrictions: Option<&[NormalizedRestriction]>,
) -> Option<Vec<NormalizedRestriction>> {
    // Requested allow rules replace inherited allows, while deny rules from both sides are kept.
    match (auth_restrictions, requested_restrictions) {
        (None, None) => None,
        (Some(auth_restrictions), None) => Some(auth_restrictions.to_vec()),
        (None, Some(requested_restrictions)) => Some(requested_restrictions.to_vec()),
        (Some(auth_restrictions), Some(requested_restrictions)) => {
            let auth_allows = auth_restrictions
                .iter()
                .filter(|restriction| restriction.permission != Permission::DENY)
                .cloned()
                .collect::<Vec<_>>();
            let requested_allows = requested_restrictions
                .iter()
                .filter(|restriction| restriction.permission != Permission::DENY)
                .cloned()
                .collect::<Vec<_>>();

            let mut effective = if requested_allows.is_empty() {
                auth_allows
            } else {
                requested_allows
            };

            for restriction in auth_restrictions
                .iter()
                .chain(requested_restrictions.iter())
            {
                if restriction.permission != Permission::DENY || effective.contains(restriction) {
                    continue;
                }

                effective.push(restriction.clone());
            }
            Some(effective)
        }
    }
}

/// A credential never exceeds the caller's own grant, so any member who may
/// read part of the group data may take one; only a caller left without an
/// allowed scope is refused.
pub(crate) async fn authorize_credential_issuance(
    auth: &AuthContext,
    state: &ServerState,
    group_id: Ulid,
    effective_restrictions: Option<&[NormalizedRestriction]>,
) -> ServerResult<()> {
    let group_root = group_permission_path(state.get_realm_id(), group_id, state.get_node_id());
    let effective_auth = AuthContext {
        path_restrictions: effective_restrictions.map(serialize_restrictions),
        ..auth.clone()
    };

    let Some(effective_restrictions) = effective_restrictions else {
        for permission in [Permission::WRITE, Permission::READ] {
            match crate::auth::ensure_permission(
                state,
                &effective_auth,
                group_root.to_string(),
                permission,
            )
            .await
            {
                Ok(()) => return Ok(()),
                Err(ServerError::Forbidden) => {}
                Err(error) => return Err(error),
            }
        }
        // A member whose roles reach only part of the group data may still take
        // a credential: authorization uses the derived roots, while probing the
        // bare directory would ask a `/**` grant to match the directory itself.
        let rules = aruna_runner::driver::drive(
            aruna_ops_identity::auth::request_authorization::rules_operation(
                &effective_auth,
                &group_root,
            ),
            &state.get_ctx(),
        )
        .await
        .map_err(|error| match error {
            // An unknown or deleted group is a refusal, not a server fault.
            AuthorizationError::DocNotFound
            | AuthorizationError::GroupNotFound
            | AuthorizationError::InvalidRealmId
            | AuthorizationError::InvalidGroupId => ServerError::Forbidden,
            _ => ServerError::InternalError(error.into()),
        })?;
        let roots = aruna_ops_identity::auth::request_authorization::reachable_roots(
            &rules,
            &effective_auth,
            &group_root,
        );
        if roots.is_empty() {
            return Err(ServerError::Forbidden);
        }
        return Ok(());
    };

    for restriction in effective_restrictions {
        if restriction.permission == Permission::DENY {
            continue;
        }

        match crate::auth::ensure_permission(
            state,
            &effective_auth,
            restriction.scope.authorization_probe_path(),
            restriction.permission.clone(),
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(ServerError::Forbidden) => continue,
            Err(err) => return Err(err),
        }
    }

    Err(ServerError::Forbidden)
}

fn pattern_reaches_group(pattern: &str, group_root: &str) -> bool {
    if pattern.starts_with(group_root) {
        return true;
    }

    let literal_prefix = pattern
        .split(['*', '?', '[', ']', '{', '}'])
        .next()
        .unwrap_or_default()
        .trim_end_matches('/');

    if literal_prefix.is_empty() {
        return true;
    }

    path_within(group_root, literal_prefix) || path_within(literal_prefix, group_root)
}

fn path_within(path: &str, root: &str) -> bool {
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn parse_permission(permission: &str) -> ServerResult<Permission> {
    match permission.to_ascii_uppercase().as_str() {
        "READ" => Ok(Permission::READ),
        "WRITE" => Ok(Permission::WRITE),
        "DENY" => Ok(Permission::DENY),
        _ => Err(ServerError::BadRequestReason(format!(
            "restriction permission {permission} must be READ, WRITE or DENY"
        ))),
    }
}

#[cfg(test)]
mod tests;
