//! Looks up S3 signing secrets and authorizes each S3 request against permissions and policy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::scope::resolve_scope;
use super::server::S3OpLabel;
use super::service::forward::forwarded_digest;
use super::util::{anonymous_read_allowed, operation_permission};
use crate::object_key::ObjectKey;
use crate::rate_limit::{LocalKey, LocalLease, LocalPermit};
use crate::s3::query_keys::QueryKeys;
use crate::s3::service::view::InputView;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::compute::{SecretBytes, SharedSecret};
use aruna_core::credential_encryption::{CredentialEncryptionKey, EncryptedS3Secret};
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::query::{GrantOwner, QueryGrant};
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_core::structs::identity::auth::{AuthContext, Permission, SessionKind, SessionRef};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::s3_session::S3Session;
use aruna_core::structs::storage::blob::{
    BucketInfo, UserAccess, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::distribution::delegation::{
    COPY_READ_HEADER, DELEGATION_HEADER, Payload, SignedDelegation,
};
use aruna_core::structs::storage::encryption::TokenCredential;
use aruna_core::structs::storage::share::SHARE_CREDENTIAL_PREFIX;
use aruna_core::structs::storage::table_bucket::{TableClass, TableWrite};
use aruna_core::user::id::UserId;
use aruna_ops_data::distribution::accept_delegation::DelegateError;
use aruna_ops_data::distribution::delegate::accept_delegation;
use aruna_ops_data::distribution::routing::{delegated_range, delegated_read};
use aruna_ops_data::s3::access::admit::{
    AdmissionFailure, AdmitOwnerConfig, AdmitOwnerError, AdmitOwnerOperation, PathError,
    PathRequest, build_authorization_path, check_credential_usable,
};
use aruna_ops_data::s3::access::get::{GetAccessError, GetAccessOperation};
use aruna_ops_data::s3::bucket::metadata::ReadIncarnationOperation;
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_ops_data::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use aruna_ops_data::s3::session::S3SessionError;
use aruna_ops_data::s3::session::get::GetS3Operation;
use aruna_ops_data::s3::session::touch::{TouchS3Config, TouchS3Operation};
use aruna_ops_data::staging::offered_directory::OfferedDirectoryError;
use aruna_ops_identity::auth::bearer_token::{AccountDeactivatedOperation, UserCutoffOperation};
use aruna_ops_identity::auth::enforcement::EnforcePolicyOperation;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_work::jobs::workflow::input_view::view_job;
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{HeaderMap, Uri};
use s3s::access::{S3Access, S3AccessContext};
use s3s::auth::{S3Auth, SecretKey};
use s3s::path::S3Path;
use s3s::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tracing::debug;
use zeroize::Zeroizing;

tokio::task_local! {
    /// The session token hash of the request being verified, which selects its signing secret.
    static REQUEST_TOKEN: Option<String>;
}

/// Runs `future` with the request's session token available to secret lookup.
pub(crate) async fn with_request_token<F: Future>(token: Option<String>, future: F) -> F::Output {
    REQUEST_TOKEN.scope(token, future).await
}

pub(crate) fn request_token(headers: &HeaderMap, uri: &Uri) -> Option<String> {
    request_token_hash(headers, uri).ok()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Access {
    Read,
    Write,
}

pub use aruna_ops_data::s3::access::admit::Action;

/// Marks a request that arrived with a delegation; it is never forwarded again, and its body
/// is checked against the binding the issuer signed.
#[derive(Clone, Debug)]
pub(crate) struct DelegatedRequest {
    pub issuer: NodeId,
    pub nonce: [u8; 16],
    pub payload: Payload,
    /// The issuer asked this node as a copy, so a current read is answered and marked stale.
    pub copy_read: bool,
    /// The share session a link's request runs as; its listing shows only what it may read.
    pub share: Option<AuthContext>,
}

/// The body binding each forwarded operation must carry.
fn payload_fits(operation: &str, payload: &Payload) -> bool {
    match operation {
        "PutObject" | "UploadPart" => matches!(payload, Payload::Framed { .. }),
        "CompleteMultipartUpload" => matches!(payload, Payload::Digest(_)),
        _ => matches!(payload, Payload::Empty),
    }
}

/// The S3 operations a member forwards to a range's coordinator, or reads to a holder.
const DELEGATED_OPERATIONS: &[&str] = &[
    "PutObject",
    "DeleteObject",
    "CreateMultipartUpload",
    "UploadPart",
    "CompleteMultipartUpload",
    "AbortMultipartUpload",
    "ListParts",
    "CopyObject",
    "UploadPartCopy",
    "ListObjectsV2",
    "ListObjectVersions",
    "ListMultipartUploads",
    "GetObject",
    "HeadObject",
];

/// Forwarded listings address a bucket and name their key range in the query.
fn delegated_listing(operation: &str) -> bool {
    matches!(
        operation,
        "ListObjectsV2" | "ListObjectVersions" | "ListMultipartUploads"
    )
}

#[derive(Clone)]
pub struct AuthProvider {
    pub(crate) driver_ctx: Arc<DriverContext>,
    pub(crate) realm_id: RealmId,
    pub(crate) node_id: NodeId,
    pub(crate) encryption_key: CredentialEncryptionKey,
    pub(crate) rate_limits: Arc<crate::rate_limit::ApiRateLimits>,
    /// The in-memory credentials of query workers.
    pub(crate) query_keys: QueryKeys,
    /// Only the loopback listener of query workers accepts their credentials.
    pub(crate) query_access: bool,
}

/// The writes a query's result needs: one object, by a single request or by multipart.
fn query_write(operation_name: &str) -> bool {
    matches!(
        operation_name,
        "PutObject"
            | "CreateMultipartUpload"
            | "UploadPart"
            | "CompleteMultipartUpload"
            | "AbortMultipartUpload"
    )
}

/// The answer to an unknown or refused access key, the same for every kind of key.
fn unknown_key() -> s3s::S3Error {
    s3_error!(
        InvalidAccessKeyId,
        "The Access Key Id you provided does not exist in our records."
    )
}

#[async_trait::async_trait]
impl S3Auth for AuthProvider {
    async fn get_secret_key(&self, access_key_id: &str) -> S3Result<SecretKey> {
        if QueryKeys::is_query_key(access_key_id) {
            let secret = self
                .query_access
                .then(|| self.query_keys.secret(access_key_id));
            let secret = secret.flatten().ok_or_else(unknown_key)?;
            return Ok(SecretKey::from(secret.as_str()));
        }
        if S3Session::is_session_key(access_key_id) {
            let session = self.query_session(access_key_id).await?;
            if session.issued_by != *self.node_id.as_bytes() {
                return Err(s3_error!(
                    InvalidAccessKeyId,
                    "The Access Key Id you provided does not exist in our records."
                ));
            }
            let token = REQUEST_TOKEN.try_with(Clone::clone).ok().flatten();
            let secret = session
                .open_secret_for(&self.encryption_key, token.as_deref(), SystemTime::now())
                .map_err(|_| {
                    s3_error!(
                        InvalidAccessKeyId,
                        "The Access Key Id you provided does not exist in our records."
                    )
                })?;
            return Ok(SecretKey::from(secret));
        }
        let user_access = self.query_user_access(access_key_id).await?;
        // Only the issuing node can decrypt this secret; copied or rebound records never open.
        if user_access.issued_by != *self.node_id.as_bytes() {
            return Err(s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            ));
        }
        let secret = user_access.open_secret(&self.encryption_key).map_err(|_| {
            s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            )
        })?;
        Ok(SecretKey::from(secret))
    }
}

#[async_trait::async_trait]
impl S3Access for AuthProvider {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        // Label request metrics with the resolved operation as early as possible.
        let operation_name = cx.s3_op().name().to_string();
        if let Some(label) = cx.extensions_mut().get::<S3OpLabel>() {
            label.set(&operation_name);
        }

        // Evaluate action from S3 operation name
        let action = operation_permission(&operation_name)
            .ok_or_else(|| s3_error!(InvalidRequest, "Unknown Operation"))?;

        // An object key is accepted only on GetObject, in a signed header.
        let object_key = request_object_key(cx.headers(), cx.uri(), &operation_name)?;

        // Unsigned requests are checked as the Everyone principal, but only for
        // the public object-byte read surface.
        let access_key_id = match cx
            .credentials()
            .map(|credentials| credentials.access_key.clone())
        {
            Some(access_key_id) => access_key_id,
            None if cx.headers().contains_key(DELEGATION_HEADER) => {
                return self.check_delegated(cx, action).await;
            }
            None => return self.check_anonymous(cx, action).await,
        };

        let now = SystemTime::now();
        let query = QueryKeys::is_query_key(&access_key_id);
        let mut query_grant = None;
        let (user_access, permit, session_token_hash) = if query {
            let (user_access, permit, grant) = self
                .admit_query(cx, &access_key_id, &action, &operation_name)
                .await?;
            query_grant = Some(grant);
            (user_access, permit, None)
        } else if S3Session::is_session_key(&access_key_id) {
            let session = self.query_session(&access_key_id).await?;
            let token_hash = request_token_hash(cx.headers(), cx.uri())?;
            let permit = self.admit_session(&session, &token_hash, now)?;
            (session.as_user_access(), permit, Some(token_hash))
        } else {
            let token = credential_token(cx.headers(), cx.uri(), &access_key_id)?;
            let user_access = self.query_user_access(&access_key_id).await?;
            let permit = self.admit_credential(&user_access)?;
            if let Some(token) = token {
                cx.extensions_mut().insert(token);
            }
            (user_access, permit, None)
        };
        let lease = cx
            .extensions_mut()
            .get::<LocalLease>()
            .cloned()
            .unwrap_or_default();
        lease.replace(permit);
        cx.extensions_mut().insert(lease);

        // Decryption proves this node issued the credential; it must still belong to the realm.
        let credential = session_token_hash.is_none();
        // A query credential was minted in memory by this node for this call.
        if !query {
            let (user_id, issued_by) = (user_access.user_identity, user_access.issued_by);
            self.admit_owner(&access_key_id, &user_id, issued_by, credential)
                .await?;
        }

        // A run's own credential reads its input view; each read is authorized at its source.
        let view = (cx.s3_path().get_bucket_name())
            .filter(|_| !query)
            .and_then(|bucket| view_job(&access_key_id, bucket));
        if let Some(job_id) = view {
            if !matches!(action, Action::Read) {
                return Err(s3_error!(AccessDenied, "The input view is read only"));
            }
            cx.extensions_mut().insert(InputView { job_id });
            cx.extensions_mut().insert(user_access);
            return Ok(());
        }

        // A node-owned grant reads only the scopes and incarnation it was admitted with.
        if let Some(grant) = query_grant.as_ref().filter(|grant| grant.node_owned()) {
            cx.extensions_mut().insert(user_access);
            cx.extensions_mut().insert(grant.clone());
            if let Some(key) = object_key {
                cx.extensions_mut().insert(ObjectKey(Ok(Some(key))));
            }
            return Ok(());
        }

        let required_permission = match &action {
            Action::Read => Permission::READ,
            Action::Write => Permission::WRITE,
        };

        let mut user_access = user_access;
        let (path, built) = self.authorization_path(cx, &mut user_access).await?;
        let auth_context = query_context(built, query_grant.as_ref())?;

        // An offered directory is an observation of the owner's own files: it is
        // served read-only, so no write may claim to change it. A table bucket takes
        // only the writes of its layout, each bound to the bucket incarnation.
        if matches!(action, Action::Write)
            && let Some(bucket) = cx.s3_path().get_bucket_name().map(str::to_owned)
        {
            let key = match cx.s3_path() {
                S3Path::Object { key, .. } => Some(key.to_string()),
                _ => None,
            };
            let version = (cx.uri().query().unwrap_or_default().split('&'))
                .any(|pair| pair.starts_with("versionId="));
            let guard = BucketGuardOperation::for_s3(
                bucket.as_str(),
                &operation_name,
                key.as_deref(),
                version,
            );
            drive(guard, self.driver_ctx.as_ref())
                .await
                .map_err(map_guard_error)?;
            if let Some(table) = self.table_write(&bucket, &operation_name).await? {
                cx.extensions_mut().insert(table);
            }
        }

        // Reuse this request context for ordinary and per-object policy checks.
        let extras = request_extras(cx, &operation_name);

        // DeleteObjects checks its body keys in the handler after these credential checks.
        if cx.s3_op().name() != "DeleteObjects" {
            match drive(
                AuthorizeOperation::new(
                    self.realm_id,
                    &auth_context,
                    &path,
                    &required_permission,
                    extras.clone(),
                ),
                self.driver_ctx.as_ref(),
            )
            .await
            {
                Ok(()) => {}
                Err(AuthorizeError::PermissionDenied) if is_listing_operation(&operation_name) => {
                    self.admit_subpath_listing(
                        cx,
                        &user_access,
                        &auth_context,
                        &path,
                        extras.clone(),
                    )
                    .await?;
                }
                Err(error) => return Err(map_authorize_error(error)),
            }
        }

        if let Some(token_hash) = session_token_hash {
            let config = TouchS3Config {
                access_key: access_key_id,
                token_hash,
                now,
                issued_by: *self.node_id.as_bytes(),
            };
            let seed = config.access_key.clone();
            let build = || TouchS3Operation::new(config.clone());
            drive_retry(build, self.driver_ctx.as_ref(), seed.as_bytes())
                .await
                .map_err(map_session_error)?;
        }

        cx.extensions_mut().insert(extras);
        cx.extensions_mut().insert(user_access);
        // Link reads authorize their target as this caller was admitted, session included.
        cx.extensions_mut().insert(auth_context);
        if let Some(grant) = query_grant {
            cx.extensions_mut().insert(grant);
        }
        if let Some(key) = object_key {
            cx.extensions_mut().insert(ObjectKey(Ok(Some(key))));
        }
        Ok(())
    }
}

/// Listings a member holding only part of a bucket may still run, because their
/// result is narrowed to that part. The location probe leads the listings every
/// AWS client makes, so it is admitted with them.
impl AuthProvider {
    /// The class an admitted write on a table bucket takes, bound to the bucket incarnation.
    async fn table_write(&self, bucket: &str, operation: &str) -> S3Result<Option<TableWrite>> {
        let row = drive(ReadTableOperation::new(bucket), self.driver_ctx.as_ref()).await;
        let row = row.map_err(|error| s3_error!(InternalError, "{error}"))?;
        let class = match operation {
            "DeleteObject" => TableClass::ReleaseDelete,
            "DeleteBucket" => TableClass::Teardown,
            _ => TableClass::DataOrMetadata,
        };
        Ok(row.map(|row| TableWrite {
            class,
            incarnation: row.incarnation,
        }))
    }
}

fn is_listing_operation(operation_name: &str) -> bool {
    matches!(
        operation_name,
        "ListBuckets" | "HeadBucket" | "GetBucketLocation" | "ListObjects" | "ListObjectsV2"
    )
}

/// Maps an authorization failure to an S3 error, keeping RBAC and policy denials
/// indistinguishable and control-plane failures fail-closed. Exhausted
/// transaction-cleanup capacity is retryable, so it stays a `SlowDown`.
pub(super) fn map_authorize_error(error: AuthorizeError) -> s3s::S3Error {
    match error {
        AuthorizeError::Storage(StorageError::CleanupCapacity) => {
            s3_error!(SlowDown, "Reduce your request rate")
        }
        AuthorizeError::CheckFailed(_) | AuthorizeError::Storage(_) => {
            s3_error!(InternalError, "Failed to check permissions")
        }
        _ => s3_error!(AccessDenied, "Permission denied"),
    }
}

/// Threads the S3 operation, query parameters (last value wins), and an
/// allowlisted, lowercased header subset into the policy context. Object bytes
/// are never buffered, so the body stays absent.
fn request_extras(cx: &S3AccessContext<'_>, operation_name: &str) -> PolicyRequestExtras {
    let mut params = BTreeMap::new();
    if let Some(query) = cx.uri().query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            params.insert(key.into_owned(), value.into_owned());
        }
    }
    let mut headers = BTreeMap::new();
    for (name, value) in cx.headers() {
        let name = name.as_str();
        if header_allowed(name)
            && let Ok(value) = value.to_str()
        {
            headers.insert(name.to_string(), value.to_string());
        }
    }
    PolicyRequestExtras {
        operation: format!("s3.{operation_name}"),
        params,
        headers,
        body: None,
    }
}

/// Header allowlist for policy context; authorization and cookies never appear.
fn header_allowed(name: &str) -> bool {
    matches!(
        name,
        "content-type" | "content-length" | "x-amz-tagging" | "x-amz-acl"
    ) || name.starts_with("x-amz-meta-")
}

fn request_token_hash(headers: &HeaderMap, uri: &Uri) -> S3Result<String> {
    let mut token = None;
    for value in headers.get_all("x-amz-security-token") {
        let value = value
            .to_str()
            .map_err(|_| s3_error!(InvalidToken, "Invalid session token"))?;
        if token.replace(value.to_string()).is_some() {
            return Err(s3_error!(InvalidToken, "Invalid session token"));
        }
    }
    if let Some(query) = uri.query() {
        for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if name != "X-Amz-Security-Token" {
                continue;
            }
            if token.replace(value.into_owned()).is_some() {
                return Err(s3_error!(InvalidToken, "Invalid session token"));
            }
        }
    }
    token
        .map(|token| S3Session::hash_token(&token))
        .ok_or_else(|| s3_error!(MissingAuthenticationToken, "Session token is required"))
}

const TOKEN_HEADER: &str = "x-amz-security-token";
const TOKEN_QUERY: &str = "X-Amz-Security-Token";
const OBJECT_KEY_HEADER: &str = "x-aruna-object-key";

/// Hides every token and object key header value from formatting, so a logged request shows
/// neither.
pub(crate) fn hide_tokens(headers: &mut HeaderMap) {
    for name in [TOKEN_HEADER, OBJECT_KEY_HEADER] {
        if let http::header::Entry::Occupied(mut entry) = headers.entry(name) {
            for value in entry.iter_mut() {
                value.set_sensitive(true);
            }
        }
    }
}

/// The object key of a GetObject request. It must be one SigV4 signed header and never come
/// with a presigned URL, so the request signature covers it.
fn request_object_key(
    headers: &HeaderMap,
    uri: &Uri,
    operation: &str,
) -> S3Result<Option<SharedSecret>> {
    let mut values = headers.get_all(OBJECT_KEY_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let presigned = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .any(|(name, _)| name == "X-Amz-Signature");
    if values.next().is_some()
        || presigned
        || operation != "GetObject"
        || !signs_header(headers, OBJECT_KEY_HEADER)
    {
        return Err(s3_error!(
            AccessDenied,
            "The object key must be a signed header of a GetObject request"
        ));
    }
    let mut bytes = Zeroizing::new([0u8; 32]);
    match STANDARD.decode_slice(value.as_bytes(), &mut bytes[..]) {
        Ok(32) if value.len() == 44 => {
            Ok(Some(SharedSecret::new(SecretBytes::new(bytes.to_vec()))))
        }
        _ => Err(s3_error!(
            InvalidArgument,
            "The object key header is malformed"
        )),
    }
}

/// Whether the request carries a query token for anything but a session key. Such a token
/// would sit in the logged URI, so it is refused before the request is parsed.
pub(crate) fn query_token_refused(headers: &HeaderMap, uri: &Uri) -> bool {
    let query = uri.query().unwrap_or_default();
    let mut tokens = 0;
    let mut credentials = 0;
    let mut legacy = false;
    let mut presigned = false;
    let mut access_key = None;
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match name.as_ref() {
            TOKEN_QUERY => tokens += 1,
            "X-Amz-Credential" => {
                credentials += 1;
                access_key = value.split('/').next().map(str::to_string);
            }
            "AWSAccessKeyId" | "Signature" => legacy = true,
            "X-Amz-Signature" => presigned = true,
            _ => {}
        }
    }
    if tokens == 0 {
        return false;
    }
    let authorizations = headers.get_all(http::header::AUTHORIZATION).iter().count();
    if tokens != 1
        || credentials > 1
        || authorizations > 1
        || ((credentials != 0 || presigned) && authorizations != 0)
        || headers.contains_key(TOKEN_HEADER)
        || legacy
    {
        return true;
    }
    !access_key
        .or_else(|| authorization_key(headers).map(str::to_string))
        .is_some_and(|key| S3Session::is_session_key(&key))
}

fn authorization_key(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(http::header::AUTHORIZATION)?.to_str().ok()?;
    let value = value.strip_prefix("AWS4-HMAC-SHA256 ")?;
    let mut credentials = value
        .split(',')
        .filter_map(|field| field.trim().strip_prefix("Credential="));
    let credential = credentials.next()?;
    if credentials.next().is_some() {
        return None;
    }
    credential.split('/').next()
}

/// Refuses unsupported long-lived token authentication before s3s logs canonical strings.
pub(crate) fn header_token_refused(headers: &HeaderMap, uri: &Uri) -> bool {
    if !headers.contains_key(TOKEN_HEADER) {
        return false;
    }
    let query: Vec<_> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()).collect();
    if query
        .iter()
        .any(|(name, _)| name == "Signature" || name == "AWSAccessKeyId")
    {
        let credentials: Vec<_> = query
            .iter()
            .filter(|(name, _)| name == "AWSAccessKeyId")
            .collect();
        return headers.get_all(TOKEN_HEADER).iter().count() != 1
            || headers.contains_key(http::header::AUTHORIZATION)
            || query
                .iter()
                .any(|(name, _)| name == "X-Amz-Credential" || name == "X-Amz-Signature")
            || credentials.len() != 1
            || !S3Session::is_session_key(&credentials[0].1)
            || query.iter().filter(|(name, _)| name == "Signature").count() != 1;
    }
    if !headers.contains_key(http::header::AUTHORIZATION) {
        let credentials: Vec<_> = query
            .iter()
            .filter(|(name, _)| name == "X-Amz-Credential")
            .collect();
        return headers.get_all(TOKEN_HEADER).iter().count() != 1
            || credentials.len() != 1
            || !credentials[0]
                .1
                .split('/')
                .next()
                .is_some_and(S3Session::is_session_key)
            || query
                .iter()
                .filter(|(name, _)| name == "X-Amz-Algorithm")
                .count()
                != 1
            || !query
                .iter()
                .any(|(name, value)| name == "X-Amz-Algorithm" && value == "AWS4-HMAC-SHA256");
    }
    headers.get_all(TOKEN_HEADER).iter().count() != 1
        || headers.get_all(http::header::AUTHORIZATION).iter().count() != 1
        || query
            .iter()
            .any(|(name, _)| name == "X-Amz-Credential" || name == "X-Amz-Signature")
        || !headers
            .get(http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .strip_prefix("AWS ")
                    .and_then(|value| value.split_once(':'))
                    .is_some_and(|(key, _)| S3Session::is_session_key(key))
                    || authorization_key(headers).is_some_and(|key| {
                        S3Session::is_session_key(key) || signs_header(headers, TOKEN_HEADER)
                    })
            })
}

/// Whether the one SigV4 `Authorization` header lists `name` among its signed headers.
/// Only a strict form that s3s reads the same way counts; anything else signs nothing.
pub(crate) fn signs_header(headers: &HeaderMap, name: &str) -> bool {
    let mut values = headers.get_all(http::header::AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    value
        .to_str()
        .ok()
        .and_then(signed_names)
        .is_some_and(|names| names.split(';').any(|signed| signed == name))
}

/// The SignedHeaders list of `AWS4-HMAC-SHA256 Credential=<key>/<date>/<region>/<service>/
/// aws4_request, SignedHeaders=<names>, Signature=<hex>`, with the spacing s3s accepts.
fn signed_names(value: &str) -> Option<&str> {
    let blank = |c: char| c == ' ' || c == '\t';
    let rest = value
        .strip_prefix("AWS4-HMAC-SHA256")?
        .strip_prefix(blank)?;
    let (credential, rest) = rest
        .trim_start_matches(blank)
        .strip_prefix("Credential=")?
        .split_once(',')?;
    let (names, rest) = rest
        .trim_start_matches(blank)
        .strip_prefix("SignedHeaders=")?
        .split_once(',')?;
    let signature = rest
        .trim_start_matches(blank)
        .strip_prefix("Signature=")?
        .trim_end_matches(blank);
    let part = |part: &str| !part.is_empty() && !part.contains([',', '/', ';', ' ', '\t', '=']);
    let date = |date: &str| date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit());
    // s3s refuses any other region after the signature check.
    let region = |region: &str| {
        !region.is_empty()
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    let scope: Vec<&str> = credential.split('/').collect();
    let scoped = matches!(scope[..], [key, day, zone, service, "aws4_request"]
        if part(key) && date(day) && region(zone) && part(service));
    let token = |name: &str| {
        !name.is_empty()
            && name.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || b"!#$%&'*+-.^_`|~".contains(&b)
            })
    };
    let hex = signature.len() == 64
        && signature
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    (scoped && names.split(';').all(token) && hex).then_some(names)
}

/// The token credential a long-lived key sends in a signed `x-amz-security-token` header.
/// A query token, a presigned request or an unsigned or malformed token is refused.
fn credential_token(
    headers: &HeaderMap,
    uri: &Uri,
    access_key: &str,
) -> S3Result<Option<TokenCredential>> {
    let invalid = || s3_error!(InvalidToken, "Invalid security token");
    let (mut query_token, mut presigned) = (false, false);
    let query = uri.query().unwrap_or_default();
    for (name, _) in url::form_urlencoded::parse(query.as_bytes()) {
        query_token |= name == TOKEN_QUERY;
        presigned |= name == "X-Amz-Signature";
    }
    if query_token {
        return Err(invalid());
    }
    let mut values = headers.get_all(TOKEN_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() || presigned || !signs_header(headers, TOKEN_HEADER) {
        return Err(invalid());
    }
    TokenCredential::parse(access_key, value.as_bytes())
        .map(Some)
        .ok_or_else(invalid)
}

fn map_session_error(error: S3SessionError) -> s3s::S3Error {
    match error {
        S3SessionError::NotFound | S3SessionError::WrongIssuer => s3_error!(
            InvalidAccessKeyId,
            "The Access Key Id you provided does not exist in our records."
        ),
        S3SessionError::InvalidToken => s3_error!(InvalidToken, "Invalid session token"),
        S3SessionError::Expired => s3_error!(ExpiredToken, "Session token has expired"),
        _ => s3_error!(InternalError, "Failed to update session activity"),
    }
}

fn map_guard_error(error: BucketGuardError) -> s3s::S3Error {
    match error {
        BucketGuardError::TableBucket(bucket) => s3_error!(
            AccessDenied,
            "Bucket {bucket} is a table bucket and takes no such write"
        ),
        error => map_offered_error(error.into()),
    }
}

fn map_offered_error(error: OfferedDirectoryError) -> s3s::S3Error {
    match error {
        OfferedDirectoryError::ReadOnly(bucket) => s3_error!(
            AccessDenied,
            "Bucket {bucket} is an offered directory and is read-only"
        ),
        error => s3_error!(InternalError, "{}", error),
    }
}

impl AuthProvider {
    /// A write another member verified and forwarded: the delegation must come from a realm
    /// infrastructure node, match this exact request and be unused, and the user must hold
    /// the permission on this node's own path (D33).
    async fn check_delegated(&self, cx: &mut S3AccessContext<'_>, action: Action) -> S3Result<()> {
        let denied = |reason: &str| s3_error!(AccessDenied, "Delegation refused: {reason}");
        let operation = cx.s3_op().name();
        if !DELEGATED_OPERATIONS.contains(&operation) {
            return Err(denied("operation is not forwarded"));
        }
        let mut values = cx.headers().get_all(DELEGATION_HEADER).iter();
        let (Some(value), None) = (values.next(), values.next()) else {
            return Err(denied("one delegation header is required"));
        };
        let signed = value
            .to_str()
            .ok()
            .and_then(|value| SignedDelegation::decode(value).ok())
            .ok_or_else(|| denied("malformed delegation"))?;
        let now = aruna_clock::unix_timestamp_secs();
        let accepted = match accept_delegation(self.driver_ctx.node_and_realm(), &signed, now) {
            Ok(accept) => drive(accept, &self.driver_ctx).await,
            Err(error) => Err(error),
        };
        let delegation = match accepted {
            Ok(delegation) => delegation,
            Err(DelegateError::Unavailable) => {
                return Err(s3_error!(
                    ServiceUnavailable,
                    "The delegation could not be checked"
                ));
            }
            Err(error) => return Err(denied(&error.to_string())),
        };
        let listing = delegated_listing(operation);
        let addressed =
            match listing {
                true => (cx.s3_path().get_bucket_name())
                    .map(|bucket| (bucket.to_owned(), String::new())),
                false => (cx.s3_path().as_object())
                    .map(|(bucket, key)| (bucket.to_owned(), key.to_owned())),
            };
        let Some((bucket, key)) = addressed else {
            return Err(denied("requests must address an object"));
        };
        let digest = forwarded_digest(cx.method(), &bucket, &key, cx.uri().query(), cx.headers());
        let copy_source =
            (cx.headers().get("x-amz-copy-source")).and_then(|value| value.to_str().ok());
        if delegation.operation != operation
            || delegation.copy_source.as_deref() != copy_source
            || delegation.bucket != bucket
            || delegation.key != key
            || delegation.request_digest != digest
            || !payload_fits(operation, &delegation.payload)
        {
            return Err(denied("the delegation names another request"));
        }
        let Some(bucket_info) = self.find_bucket_info(&bucket).await? else {
            return Err(s3_error!(
                NoSuchBucket,
                "The specified bucket does not exist."
            ));
        };
        let member = bucket_info
            .distribution
            .as_ref()
            .is_some_and(|binding| binding.set_id == delegation.set_id);
        if !member || bucket_info.group_id != delegation.group_id {
            return Err(denied(
                "the bucket is not this member of the distributed bucket",
            ));
        }
        // The named range may predate a split; reads need its records here, writes its coordinator.
        if let Some(binding) = bucket_info.distribution.as_ref().filter(|_| !listing) {
            let context = self.driver_ctx.as_ref();
            let routed = match matches!(operation, "GetObject" | "HeadObject") {
                true => drive(delegated_read(binding, delegation.range_id, &key), context).await,
                false => drive(delegated_range(binding, delegation.range_id, &key), context).await,
            };
            routed.map_err(|error| crate::s3::error::guard_error(&error))?;
        }
        // The issuer signs the credential id, so a share link's visit stays a share session.
        let session = (delegation.credential_id)
            .strip_prefix(SHARE_CREDENTIAL_PREFIX)
            .map(|sid| SessionRef {
                sid: sid.to_string(),
                kind: SessionKind::Share,
                name: None,
                via: None,
            });
        let auth_context = AuthContext {
            user_id: delegation.user_id,
            realm_id: self.realm_id,
            path_restrictions: delegation.restrictions.clone(),
            session,
        };
        let path = match listing {
            true => {
                bucket_permission_path(self.realm_id, bucket_info.group_id, self.node_id, &bucket)
            }
            false => object_permission_path(
                self.realm_id,
                bucket_info.group_id,
                self.node_id,
                &bucket,
                &key,
            ),
        };
        let extras = request_extras(cx, operation);
        // A forwarded listing needs READ, every forwarded write WRITE, on this node's path.
        let required = match action {
            Action::Read => Permission::READ,
            Action::Write => Permission::WRITE,
        };
        let user_access = UserAccess {
            access_key: delegation.credential_id.clone(),
            user_identity: delegation.user_id,
            group_id: delegation.group_id,
            secret: EncryptedS3Secret::empty(),
            expiry: SystemTime::UNIX_EPOCH + Duration::from_secs(delegation.credential_expiry),
            path_restrictions: delegation.restrictions.clone(),
            issued_by: *delegation.issuer.as_bytes(),
            revoked_at: None,
        };
        let authorized = drive(
            AuthorizeOperation::new(
                self.realm_id,
                &auth_context,
                &path,
                &required,
                extras.clone(),
            ),
            self.driver_ctx.as_ref(),
        )
        .await;
        match authorized {
            Ok(()) => {}
            // A caller with grants below the bucket lists only what they may read.
            Err(AuthorizeError::PermissionDenied) if operation == "ListObjectsV2" => {
                self.admit_subpath_listing(cx, &user_access, &auth_context, &path, extras.clone())
                    .await?;
            }
            Err(error) => return Err(map_authorize_error(error)),
        }
        let copy_read = cx.headers().contains_key(COPY_READ_HEADER);
        cx.extensions_mut().insert(extras);
        cx.extensions_mut().insert(bucket_info);
        cx.extensions_mut().insert(DelegatedRequest {
            issuer: delegation.issuer,
            nonce: delegation.nonce,
            payload: delegation.payload.clone(),
            copy_read,
            share: auth_context.session.is_some().then_some(auth_context),
        });
        cx.extensions_mut().insert(user_access);
        Ok(())
    }

    /// Anonymous access permits only concrete object bytes granted to Everyone.
    /// The bucket's group scopes the permission path.
    async fn check_anonymous(&self, cx: &mut S3AccessContext<'_>, action: Action) -> S3Result<()> {
        if !matches!(action, Action::Read) || !anonymous_read_allowed(cx.s3_op().name()) {
            return Err(s3_error!(
                AccessDenied,
                "Anonymous access is limited to object reads"
            ));
        }
        let Some((bucket, key)) = cx
            .s3_path()
            .as_object()
            .map(|(bucket, key)| (bucket.to_owned(), key.to_owned()))
        else {
            return Err(s3_error!(
                AccessDenied,
                "Anonymous requests must address an object"
            ));
        };
        let Some(bucket_info) = self.find_bucket_info(&bucket).await? else {
            return Err(s3_error!(AccessDenied, "Permission denied"));
        };
        let group_id = bucket_info.group_id;

        let path = object_permission_path(self.realm_id, group_id, self.node_id, &bucket, &key);

        let extras = request_extras(cx, cx.s3_op().name());
        drive(
            AuthorizeOperation::new(
                self.realm_id,
                &AuthContext::anonymous(self.realm_id),
                &path,
                &Permission::READ,
                extras.clone(),
            ),
            self.driver_ctx.as_ref(),
        )
        .await
        .map_err(map_authorize_error)?;

        // Handlers receive an Everyone identity scoped to this bucket's group.
        // Blank keys cannot sign downstream requests.
        cx.extensions_mut().insert(extras);
        cx.extensions_mut().insert(bucket_info);
        cx.extensions_mut().insert(UserAccess {
            access_key: String::new(),
            user_identity: UserId::nil(self.realm_id),
            group_id,
            secret: EncryptedS3Secret::empty(),
            expiry: SystemTime::now(),
            path_restrictions: None,
            issued_by: *self.node_id.as_bytes(),
            revoked_at: None,
        });
        Ok(())
    }

    /// Rejects an unusable credential before any budget is spent: a revoked or
    /// expired credential must not drain the owner's shared request rate or
    /// take one of the owner's admission permits.
    fn admit_credential(&self, user_access: &UserAccess) -> S3Result<LocalPermit> {
        self.admit_credential_at(user_access, SystemTime::now())
    }

    fn admit_credential_at(
        &self,
        user_access: &UserAccess,
        now: SystemTime,
    ) -> S3Result<LocalPermit> {
        check_credential_usable(user_access, now).map_err(|failure| match failure {
            AdmissionFailure::Revoked => s3_error!(AccessDenied, "Credential has been revoked"),
            AdmissionFailure::Expired => s3_error!(AccessDenied, "Credential has expired"),
        })?;
        // Charge the stable identity after lookup so credential rotation cannot
        // multiply the authenticated request budget.
        if self
            .rate_limits
            .check_principal(user_access.user_identity)
            .is_err()
        {
            return Err(s3_error!(SlowDown, "Reduce your request rate"));
        }
        self.rate_limits
            .try_acquire_local(LocalKey::User(user_access.user_identity))
            .ok_or_else(|| s3_error!(SlowDown, "Reduce your request rate"))
    }

    fn admit_session(
        &self,
        session: &S3Session,
        token_hash: &str,
        now: SystemTime,
    ) -> S3Result<LocalPermit> {
        if session.issued_by != *self.node_id.as_bytes() {
            return Err(s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            ));
        }
        if session.is_expired(now) {
            return Err(s3_error!(ExpiredToken, "Session token has expired"));
        }
        if !session.token_matches(token_hash, now) {
            return Err(s3_error!(InvalidToken, "Invalid session token"));
        }
        self.admit_credential_at(&session.as_user_access(), now)
    }

    /// Refuses a key whose issuer left the realm, or whose owner is cut off or deactivated. A
    /// refused stored credential is deleted at once, so it stays refused after the cutoff ages out.
    async fn admit_owner(
        &self,
        access_key_id: &str,
        user_id: &UserId,
        issued_by: [u8; 32],
        credential: bool,
    ) -> S3Result<()> {
        let operation = AdmitOwnerOperation::new(AdmitOwnerConfig {
            realm_id: self.realm_id,
            access_key: access_key_id.to_string(),
            user_id: *user_id,
            issued_by,
            revoke: credential,
        });
        drive(operation, self.driver_ctx.as_ref())
            .await
            .map_err(|error| match error {
                AdmitOwnerError::IssuerUnknown => {
                    s3_error!(InvalidAccessKeyId, "Credential issuer not in realm")
                }
                AdmitOwnerError::Revoked => {
                    s3_error!(AccessDenied, "Credential has been revoked")
                }
                AdmitOwnerError::Deactivated => s3_error!(AccessDenied, "Account is deactivated"),
                AdmitOwnerError::RevocationUnavailable => {
                    s3_error!(ServiceUnavailable, "Revocation state is unavailable")
                }
                AdmitOwnerError::AccountUnavailable => {
                    s3_error!(ServiceUnavailable, "Account state is unavailable")
                }
                AdmitOwnerError::MalformedNode => {
                    s3_error!(InternalError, "Malformed realm node id")
                }
                AdmitOwnerError::ConfigUnavailable => {
                    s3_error!(InternalError, "Failed to load realm config")
                }
                AdmitOwnerError::Io(_) => {
                    s3_error!(InternalError, "Failed to check credential owner")
                }
            })
    }

    /// Admits a query worker's request: only on the loopback listener, before the grant expires,
    /// while its caller stays active and uncut, and only inside the grant's scopes. The worker
    /// is charged to its own budget, apart from the caller's other clients.
    async fn admit_query(
        &self,
        cx: &S3AccessContext<'_>,
        access_key_id: &str,
        action: &Action,
        operation_name: &str,
    ) -> S3Result<(UserAccess, LocalPermit, QueryGrant)> {
        let grant = self
            .query_access
            .then(|| self.query_keys.grant(access_key_id));
        let grant = grant.flatten().ok_or_else(unknown_key)?;
        let now_ms = (SystemTime::now().duration_since(SystemTime::UNIX_EPOCH))
            .map_or(0, |since| since.as_millis() as u64);
        if now_ms >= grant.expires_at_ms {
            return Err(s3_error!(AccessDenied, "Credential has expired"));
        }
        let user_id = grant.auth.user_id;
        if grant.node_owned() && !matches!(action, Action::Read) {
            return Err(s3_error!(AccessDenied, "The node's collection only reads"));
        }
        // The node's own collection acts for no user, so no account state or cutoff applies.
        if let GrantOwner::Caller(token) = &grant.owner {
            self.check_status(&user_id).await?;
            let cutoff = drive(
                UserCutoffOperation::new(self.realm_id, &user_id),
                &self.driver_ctx,
            );
            let cutoff = cutoff
                .await
                .map_err(|_| s3_error!(ServiceUnavailable, "Revocation state is unavailable"))?;
            if cutoff.is_some_and(|cutoff| token.issued_at_secs < cutoff) {
                return Err(s3_error!(AccessDenied, "Credential has been revoked"));
            }
        }
        let bucket = cx.s3_path().get_bucket_name();
        let key = cx.s3_path().get_object_key();
        let scope = match (action, bucket) {
            (Action::Read, Some(bucket)) => {
                (grant.reads(bucket, key)).map(|scope| (scope.group_id, scope.incarnation))
            }
            (Action::Write, Some(bucket)) => (grant.write.as_ref())
                .filter(|_| query_write(operation_name))
                .filter(|scope| scope.bucket == bucket && Some(scope.key.as_str()) == key)
                .map(|scope| (scope.group_id, scope.incarnation)),
            (_, None) => None,
        };
        let (group_id, incarnation) =
            scope.ok_or_else(|| s3_error!(AccessDenied, "The query may not reach this object"))?;
        // A bucket dropped and created again under the name is not the bucket the query admitted.
        let bucket = bucket.unwrap_or_default();
        let current = drive(
            ReadIncarnationOperation::new(bucket),
            self.driver_ctx.as_ref(),
        );
        let current = current
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "The bucket state is unavailable"))?;
        if current != incarnation {
            return Err(s3_error!(
                AccessDenied,
                "The bucket was recreated after the query started"
            ));
        }
        let permit = self.rate_limits.try_acquire_local(LocalKey::Query(user_id));
        let permit = permit.ok_or_else(|| s3_error!(SlowDown, "Reduce your request rate"))?;
        let expiry = SystemTime::UNIX_EPOCH + Duration::from_millis(grant.expires_at_ms);
        let user_access = UserAccess {
            access_key: access_key_id.to_string(),
            user_identity: user_id,
            group_id,
            secret: aruna_core::credential_encryption::EncryptedS3Secret::empty(),
            expiry,
            path_restrictions: grant.auth.path_restrictions.clone(),
            issued_by: *self.node_id.as_bytes(),
            revoked_at: None,
        };
        Ok((user_access, permit, grant))
    }

    /// Denies every key of an account this realm's replicated record marks deactivated.
    async fn check_status(&self, user_id: &UserId) -> S3Result<()> {
        match drive(AccountDeactivatedOperation::new(user_id), &self.driver_ctx).await {
            Ok(false) => Ok(()),
            Ok(true) => Err(s3_error!(AccessDenied, "Account is deactivated")),
            Err(_) => Err(s3_error!(
                ServiceUnavailable,
                "Account state is unavailable"
            )),
        }
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn query_user_access(&self, access_key_id: &str) -> S3Result<UserAccess> {
        // Legacy-format key ids can never match a stored credential; reject them
        // before the lookup, indistinguishably from an unknown key.
        if UserAccess::build_access_key(access_key_id).is_err() {
            return Err(s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            ));
        }
        let operation = GetAccessOperation::new(access_key_id.to_string());
        match drive(operation, self.driver_ctx.as_ref()).await {
            Ok(user_access) => Ok(user_access),
            Err(GetAccessError::NotFound) => Err(s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            )),
            Err(_) => Err(s3_error!(InternalError, "Failed to query user access")),
        }
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn query_session(&self, access_key_id: &str) -> S3Result<S3Session> {
        if !S3Session::valid_access_key(access_key_id) {
            return Err(s3_error!(
                InvalidAccessKeyId,
                "The Access Key Id you provided does not exist in our records."
            ));
        }
        match drive(
            GetS3Operation::new(access_key_id.to_string()),
            self.driver_ctx.as_ref(),
        )
        .await
        {
            Ok(Some(session)) => Ok(session),
            Ok(None) | Err(S3SessionError::NotFound | S3SessionError::InvalidAccessKey) => {
                Err(s3_error!(
                    InvalidAccessKeyId,
                    "The Access Key Id you provided does not exist in our records."
                ))
            }
            Err(_) => Err(s3_error!(InternalError, "Failed to query S3 session")),
        }
    }

    async fn find_bucket_info(&self, bucket: &str) -> S3Result<Option<BucketInfo>> {
        let operation = GetBucketOperation::new(bucket.to_string());
        match drive(operation, self.driver_ctx.as_ref()).await {
            Ok(bucket_info) => Ok(Some(bucket_info)),
            Err(GetBucketError::NotFound) => Ok(None),
            Err(_) => Err(s3_error!(InternalError, "Failed to query bucket")),
        }
    }

    /// The permission path and principal of a request. A caller reading another group's bucket
    /// becomes Everyone in that group, and the found bucket goes to the handler.
    async fn authorization_path(
        &self,
        cx: &mut S3AccessContext<'_>,
        user_access: &mut UserAccess,
    ) -> S3Result<(String, AuthContext)> {
        let bucket = cx.s3_path().get_bucket_name().map(str::to_owned);
        let key = cx.s3_path().get_object_key().map(str::to_owned);
        let bucket_info = match &bucket {
            Some(bucket) => self.find_bucket_info(bucket).await?,
            None => None,
        };
        let built = build_authorization_path(PathRequest {
            realm_id: self.realm_id,
            node_id: self.node_id,
            access: user_access,
            bucket: bucket.as_deref(),
            bucket_info: bucket_info.as_ref(),
            key: key.as_deref(),
            operation: cx.s3_op().name(),
        })
        .map_err(|error| match error {
            PathError::OtherGroup => {
                s3_error!(AccessDenied, "Bucket belongs to a different group")
            }
            PathError::NoSuchBucket => {
                s3_error!(NoSuchBucket, "The specified bucket does not exist.")
            }
        })?;
        if let Some(bucket_info) = bucket_info {
            cx.extensions_mut().insert(bucket_info);
        }
        *user_access = built.access;
        Ok((built.path, built.context))
    }

    /// Admits a listing whose caller reaches only part of the requested path,
    /// and hands the resolved scope to the handler so the page stays inside it.
    /// A caller without any such scope keeps the ordinary denial.
    async fn admit_subpath_listing(
        &self,
        cx: &mut S3AccessContext<'_>,
        user_access: &UserAccess,
        auth_context: &AuthContext,
        path: &str,
        extras: PolicyRequestExtras,
    ) -> S3Result<()> {
        let has_bucket = cx.s3_path().get_bucket_name().is_some();
        let scope =
            resolve_scope(self.driver_ctx.as_ref(), self.realm_id, user_access, path).await?;
        if scope.is_empty() {
            return Err(map_authorize_error(AuthorizeError::PermissionDenied));
        }
        // The ordinary path enforces policies after RBAC, so an admitted
        // listing runs them too instead of skipping the verdict.
        drive(
            EnforcePolicyOperation::new(
                self.realm_id,
                policy_request_with(path, &Permission::READ, Some(auth_context), extras).clone(),
            ),
            self.driver_ctx.as_ref(),
        )
        .await
        .map_err(|error| map_authorize_error(AuthorizeError::Policy(error)))?;

        debug!(
            path = path,
            "Narrowing listing to the caller's permitted subpaths"
        );
        if has_bucket {
            cx.extensions_mut().insert(scope);
        }
        Ok(())
    }
}

/// The context a request is authorized as: a query reads with its caller's own authority, the
/// session and path restrictions it was admitted with, and never as Everyone of another group.
fn query_context(built: AuthContext, grant: Option<&QueryGrant>) -> S3Result<AuthContext> {
    match grant {
        None => Ok(built),
        Some(grant) if built.user_id == grant.auth.user_id => Ok(grant.auth.clone()),
        Some(_) => Err(s3_error!(
            AccessDenied,
            "The query may not read this bucket"
        )),
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries_keep_session() {
        // A query is authorized with the session its caller was admitted with, so policies on
        // the session kind hold for its reads; another user is refused.
        let realm = aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]);
        let user = UserId::local(ulid::Ulid::from_parts(1, 1), realm);
        let mut admitted = AuthContext::new(user, realm);
        admitted.session = Some(aruna_core::structs::identity::auth::SessionRef {
            sid: "session".to_string(),
            kind: aruna_core::structs::identity::auth::SessionKind::Assistant,
            name: None,
            via: None,
        });
        let grant = QueryGrant {
            auth: admitted.clone(),
            reads: Vec::new(),
            write: None,
            expires_at_ms: u64::MAX,
            owner: GrantOwner::Node,
        };
        let built = AuthContext::new(user, realm);
        assert_eq!(
            query_context(built.clone(), Some(&grant)).ok(),
            Some(admitted)
        );
        assert_eq!(query_context(built.clone(), None).ok(), Some(built));
        let other = UserId::local(ulid::Ulid::from_parts(2, 2), realm);
        assert!(query_context(AuthContext::new(other, realm), Some(&grant)).is_err());
    }

    #[test]
    fn payloads_fit_operations() {
        assert!(payload_fits(
            "PutObject",
            &Payload::Framed { checksum: None }
        ));
        assert!(!payload_fits("PutObject", &Payload::Empty));
        assert!(payload_fits(
            "CompleteMultipartUpload",
            &Payload::Digest([1; 32])
        ));
        assert!(!payload_fits(
            "CompleteMultipartUpload",
            &Payload::Framed { checksum: None }
        ));
        assert!(payload_fits("DeleteObject", &Payload::Empty));
        assert!(!payload_fits(
            "DeleteObject",
            &Payload::Framed { checksum: None }
        ));
    }
    use aruna_storage::storage::memory::MemoryStorage;

    fn provider() -> AuthProvider {
        let storage = MemoryStorage::open();
        let driver_ctx = Arc::new(DriverContext {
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
        AuthProvider {
            driver_ctx,
            realm_id: RealmId([1u8; 32]),
            node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
            encryption_key: CredentialEncryptionKey::derive(&[7u8; 32]),
            rate_limits: Arc::new(crate::rate_limit::ApiRateLimits::default()),
            query_keys: QueryKeys::default(),
            query_access: false,
        }
    }

    async fn store_access(provider: &AuthProvider, access: &UserAccess) {
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::USER_ACCESS_KEYSPACE;
        provider
            .driver_ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: USER_ACCESS_KEYSPACE.to_string(),
                key: access.access_key.as_bytes().into(),
                value: access.to_bytes().unwrap().into(),
                txn_id: None,
            })
            .await;
    }

    async fn store_session(provider: &AuthProvider, session: &S3Session) {
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::S3_SESSION_KEYSPACE;
        provider
            .driver_ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: S3_SESSION_KEYSPACE.to_string(),
                key: session.access_key.as_bytes().into(),
                value: session.to_bytes().unwrap().into(),
                txn_id: None,
            })
            .await;
    }

    /// Stores the realm config with the provider's node as a member, so it may issue keys.
    async fn store_realm(
        provider: &AuthProvider,
        mut config: aruna_core::structs::identity::realm::RealmConfigDocument,
    ) {
        use aruna_core::document::DocumentTarget;
        use aruna_core::effects::StorageEffect;
        use aruna_core::structs::identity::auth::Actor;
        use aruna_core::structs::identity::realm::RealmNodeKind;
        config.ensure_node(provider.node_id, RealmNodeKind::Server);
        let target = DocumentTarget::RealmConfig {
            realm_id: provider.realm_id,
        };
        let actor = Actor {
            node_id: provider.node_id,
            user_id: UserId::nil(provider.realm_id),
            realm_id: provider.realm_id,
        };
        provider
            .driver_ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: target.storage_keyspace().to_string(),
                key: target.storage_key(),
                value: config.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;
    }

    fn issued_access(provider: &AuthProvider, issued_by: [u8; 32]) -> UserAccess {
        use ulid::Ulid;
        let mut access = UserAccess {
            access_key: UserAccess::build_access_key(&Ulid::generate().to_string()).unwrap(),
            user_identity: UserId::local(Ulid::generate(), provider.realm_id),
            group_id: Ulid::generate(),
            secret: EncryptedS3Secret::empty(),
            expiry: SystemTime::now() + std::time::Duration::from_secs(3600),
            path_restrictions: None,
            issued_by,
            revoked_at: None,
        };
        access
            .encrypt_secret(
                &CredentialEncryptionKey::derive(&[7u8; 32]),
                "plaintext-secret",
                [3; 24],
            )
            .unwrap();
        access
    }

    fn issued_session(
        provider: &AuthProvider,
        issued_by: [u8; 32],
        expiry: SystemTime,
    ) -> S3Session {
        use ulid::Ulid;
        let mut session = S3Session {
            access_key: S3Session::build_access_key(&Ulid::generate().to_string()).unwrap(),
            user_identity: UserId::local(Ulid::generate(), provider.realm_id),
            group_id: Ulid::generate(),
            secret: EncryptedS3Secret::empty(),
            token_hash: S3Session::hash_token("temporary-token"),
            expiry,
            path_restrictions: None,
            issued_by,
            last_used_at: None,
            previous: None,
        };
        session
            .encrypt_secret(
                &CredentialEncryptionKey::derive(&[7u8; 32]),
                "temporary-secret",
                [3; 24],
            )
            .unwrap();
        session
    }

    #[tokio::test]
    async fn cutoff_denies_older() {
        // A user cutoff denies S3 keys issued before it and keeps later keys usable.
        use aruna_core::auth::{user_cutoff_expiry, user_cutoff_hash};
        use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
        use aruna_core::structs::identity::s3_session::SESSION_ACCESS_PREFIX;
        use ulid::Ulid;
        let provider = provider();
        let user = UserId::local(Ulid::generate(), provider.realm_id);
        let cutoff = aruna_clock::unix_timestamp_secs() + 60;
        let mut config = RealmConfigDocument::new(provider.realm_id, Vec::new(), 3);
        config.revoked_tokens.push(TokenRevocation {
            token_hash: user_cutoff_hash(&user),
            expires_at: user_cutoff_expiry(cutoff),
        });
        store_realm(&provider, config).await;
        let node = *provider.node_id.as_bytes();
        let older = Ulid::generate().to_string();
        let later = Ulid::from_parts((cutoff + 1) * 1000, 0).to_string();

        for key in [older.clone(), format!("{SESSION_ACCESS_PREFIX}{older}")] {
            let error = provider.admit_owner(&key, &user, node, false).await;
            let error = error.unwrap_err();
            assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);
        }
        provider
            .admit_owner(&later, &user, node, false)
            .await
            .unwrap();
        let other = UserId::local(Ulid::generate(), provider.realm_id);
        provider
            .admit_owner(&older, &other, node, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn deactivated_owner_refused() {
        // With no cutoff stored, as once it left the revocation set after 366 days, a deactivated
        // owner's credential is still refused and deleted.
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::USER_KEYSPACE;
        use aruna_core::structs::identity::realm::RealmConfigDocument;
        use aruna_core::structs::identity::user::User;
        use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
        let provider = provider();
        let config = RealmConfigDocument::new(provider.realm_id, Vec::new(), 3);
        store_realm(&provider, config).await;
        let node = *provider.node_id.as_bytes();
        let refused = issued_access(&provider, node);
        let active = issued_access(&provider, node);
        let owner = refused.user_identity;
        let user = User {
            user_id: owner,
            name: "former".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: [(DEACTIVATED_ATTRIBUTE.to_string(), "admin".to_string())].into(),
        };
        let write = StorageEffect::Write {
            key_space: USER_KEYSPACE.to_string(),
            key: owner.to_bytes().into(),
            value: postcard::to_allocvec(&user).unwrap().into(),
            txn_id: None,
        };
        provider
            .driver_ctx
            .storage_handle
            .send_storage_effect(write)
            .await;
        for access in [&refused, &active] {
            store_access(&provider, access).await;
        }

        let error = provider
            .admit_owner(&refused.access_key, &owner, node, true)
            .await
            .unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);
        let gone = provider.query_user_access(&refused.access_key).await;
        assert_eq!(
            gone.unwrap_err().code(),
            &s3s::S3ErrorCode::InvalidAccessKeyId
        );

        let owner = active.user_identity;
        provider
            .admit_owner(&active.access_key, &owner, node, true)
            .await
            .unwrap();
        assert!(provider.query_user_access(&active.access_key).await.is_ok());
    }

    #[tokio::test]
    async fn rejects_legacy_key() {
        // Legacy `{ulid}@{ulid}:workspace-{ulid}` ids must fail before any lookup.
        let provider = provider();
        let legacy = "01ARZ3NDEKTSV4RRFFQ69G5FAV@01ARZ3NDEKTSV4RRFFQ69G5FAW:workspace-01ARZ3";
        let error = provider.get_secret_key(legacy).await.unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
    }

    #[tokio::test]
    async fn revoked_spends_nothing() {
        // A revoked credential must be rejected before it charges the owner's
        // shared rate budget, so a replayed revoked key cannot starve the owner.
        let mut provider = provider();
        provider.rate_limits = Arc::new(crate::rate_limit::ApiRateLimits::for_test(1));

        let live = issued_access(&provider, *provider.node_id.as_bytes());
        let revoked = UserAccess {
            revoked_at: Some(SystemTime::now()),
            ..live.clone()
        };
        let Err(error) = provider.admit_credential(&revoked) else {
            panic!("revoked credential admitted");
        };
        assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);

        assert!(provider.admit_credential(&live).is_ok());
    }

    #[tokio::test]
    async fn decrypts_on_issuer() {
        let provider = provider();

        let local = issued_access(&provider, *provider.node_id.as_bytes());
        store_access(&provider, &local).await;
        let secret = provider.get_secret_key(&local.access_key).await.unwrap();
        assert_eq!(secret.expose(), "plaintext-secret");

        // A record issued by another node (a copied DB) yields no usable secret.
        let foreign = issued_access(&provider, [9u8; 32]);
        store_access(&provider, &foreign).await;
        let error = provider
            .get_secret_key(&foreign.access_key)
            .await
            .unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
    }

    #[tokio::test]
    async fn token_required_exact() {
        let provider = provider();
        let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000);
        let session = issued_session(
            &provider,
            *provider.node_id.as_bytes(),
            now + std::time::Duration::from_secs(600),
        );
        let uri = Uri::from_static("/");

        let missing = request_token_hash(&HeaderMap::new(), &uri).unwrap_err();
        assert_eq!(
            missing.code(),
            &s3s::S3ErrorCode::MissingAuthenticationToken
        );

        let mut headers = HeaderMap::new();
        headers.insert("x-amz-security-token", "wrong-token".parse().unwrap());
        let mismatch = request_token_hash(&headers, &uri).unwrap();
        let Err(error) = provider.admit_session(&session, &mismatch, now) else {
            panic!("mismatched session token admitted");
        };
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidToken);

        headers.insert("x-amz-security-token", "temporary-token".parse().unwrap());
        let exact = request_token_hash(&headers, &uri).unwrap();
        assert!(provider.admit_session(&session, &exact, now).is_ok());
        let Err(expired) = provider.admit_session(&session, &exact, session.expiry) else {
            panic!("expired session admitted");
        };
        assert_eq!(expired.code(), &s3s::S3ErrorCode::ExpiredToken);
    }

    #[tokio::test]
    async fn session_never_degrades() {
        let provider = provider();
        let mut long_lived = issued_access(&provider, *provider.node_id.as_bytes());
        long_lived.access_key =
            S3Session::build_access_key(&ulid::Ulid::generate().to_string()).unwrap();
        long_lived.secret = EncryptedS3Secret::empty();
        long_lived
            .encrypt_secret(&provider.encryption_key, "long-lived-secret", [3; 24])
            .unwrap();
        store_access(&provider, &long_lived).await;

        let error = provider
            .get_secret_key(&long_lived.access_key)
            .await
            .unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
    }

    #[test]
    fn query_token_supported() {
        let headers = HeaderMap::new();
        let uri = Uri::from_static("/?X-Amz-Security-Token=temporary-token");
        assert_eq!(
            request_token_hash(&headers, &uri).unwrap(),
            S3Session::hash_token("temporary-token")
        );

        let duplicate = Uri::from_static("/?X-Amz-Security-Token=one&X-Amz-Security-Token=two");
        let error = request_token_hash(&headers, &duplicate).unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidToken);
    }

    #[tokio::test]
    async fn refreshed_keeps_signed() {
        // A request signed before a refresh carries the old token and verifies with the old secret.
        use aruna_core::structs::identity::s3_session::PreviousCredential;
        let provider = provider();
        let now = SystemTime::now();
        let node = *provider.node_id.as_bytes();
        let mut old = issued_session(&provider, node, now + std::time::Duration::from_secs(120));
        old.token_hash = S3Session::hash_token("previous-token");
        old.encrypt_secret(
            &CredentialEncryptionKey::derive(&[7u8; 32]),
            "previous-secret",
            [3; 24],
        )
        .unwrap();
        let mut session = S3Session {
            expiry: now + std::time::Duration::from_secs(3_600),
            ..old.clone()
        };
        session.token_hash = S3Session::hash_token("temporary-token");
        session
            .encrypt_secret(
                &CredentialEncryptionKey::derive(&[7u8; 32]),
                "temporary-secret",
                [3; 24],
            )
            .unwrap();
        session.previous = Some(PreviousCredential {
            secret: old.secret,
            token_hash: old.token_hash.clone(),
            expiry: old.expiry,
        });
        store_session(&provider, &session).await;

        for (token, expected) in [
            (Some(old.token_hash.clone()), "previous-secret"),
            (Some(session.token_hash.clone()), "temporary-secret"),
            (None, "temporary-secret"),
        ] {
            let secret = with_request_token(token, provider.get_secret_key(&session.access_key))
                .await
                .unwrap();
            assert_eq!(secret.expose(), expected);
        }
        assert!(
            provider
                .admit_session(&session, &old.token_hash, now)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn wrong_node_rejects() {
        let provider = provider();
        let expiry = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(2_000);
        let local = issued_session(&provider, *provider.node_id.as_bytes(), expiry);
        store_session(&provider, &local).await;
        assert_eq!(
            provider
                .get_secret_key(&local.access_key)
                .await
                .unwrap()
                .expose(),
            "temporary-secret"
        );
        let foreign = issued_session(&provider, [9u8; 32], expiry);
        store_session(&provider, &foreign).await;

        let error = provider
            .get_secret_key(&foreign.access_key)
            .await
            .unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
        let Err(error) = provider.admit_session(
            &foreign,
            &S3Session::hash_token("temporary-token"),
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000),
        ) else {
            panic!("foreign session admitted");
        };
        assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
    }
}
#[test]
fn subpath_operations_limited() {
    for operation in [
        "ListBuckets",
        "HeadBucket",
        "GetBucketLocation",
        "ListObjects",
        "ListObjectsV2",
    ] {
        assert!(is_listing_operation(operation));
    }
    assert!(!is_listing_operation("PutObject"));
    assert!(!is_listing_operation("GetObject"));
}

#[cfg(test)]
mod token_tests {
    use super::*;

    /// The hex of `canary-token-key-7a2c-0000-00000`, a token no log or error may show.
    const CANARY: &str = "63616e6172792d746f6b656e2d6b65792d376132632d303030302d3030303030";
    const SIGNED: &str = "AWS4-HMAC-SHA256 Credential=TOKENKEY/20261005/us-east-1/s3/aws4_request, \
        SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";
    const UNSIGNED: &str = "AWS4-HMAC-SHA256 Credential=TOKENKEY/20261005/us-east-1/s3/aws4_request, \
        SignedHeaders=host;x-amz-date, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";

    fn headers(authorization: &str, tokens: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        let value = http::HeaderValue::from_str(authorization).unwrap();
        headers.insert(http::header::AUTHORIZATION, value);
        for token in tokens {
            headers.append(TOKEN_HEADER, http::HeaderValue::from_str(token).unwrap());
        }
        headers
    }

    fn checked(headers: &HeaderMap, uri: &'static str) -> S3Result<Option<TokenCredential>> {
        credential_token(headers, &Uri::from_static(uri), "TOKENKEY")
    }

    fn refused(result: S3Result<Option<TokenCredential>>) -> bool {
        result.is_err_and(|error| error.code() == &s3s::S3ErrorCode::InvalidToken)
    }

    #[test]
    fn signed_token_accepted() {
        let token = checked(&headers(SIGNED, &[CANARY]), "/bucket/key")
            .unwrap()
            .unwrap();
        assert_eq!(token.access_key, "TOKENKEY");
        assert_eq!(*TokenCredential::encode(token.token.bytes()), CANARY);
        // A long-lived key without a token stays an ordinary credential.
        assert!(
            checked(&headers(SIGNED, &[]), "/bucket/key")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn unsigned_token_refused() {
        assert!(refused(checked(
            &headers(UNSIGNED, &[CANARY]),
            "/bucket/key"
        )));
        assert!(refused(checked(
            &headers(SIGNED, &[CANARY, CANARY]),
            "/bucket/key"
        )));
        assert!(refused(checked(
            &headers(SIGNED, &["not-a-token"]),
            "/bucket/key"
        )));
        let short = &CANARY[..62];
        assert!(refused(checked(&headers(SIGNED, &[short]), "/bucket/key")));
    }

    #[test]
    fn presigned_token_refused() {
        // A token in the query of a long-lived key is refused before s3s logs the URI.
        let query = Uri::from_static(
            "/bucket/key?X-Amz-Credential=TOKENKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Security-Token=secret&X-Amz-Signature=00",
        );
        assert!(query_token_refused(&HeaderMap::new(), &query));
        let header_auth = Uri::from_static("/bucket/key?X-Amz-Security-Token=secret");
        assert!(query_token_refused(&headers(SIGNED, &[]), &header_auth));
        assert!(query_token_refused(&HeaderMap::new(), &header_auth));
        // Session keys keep their presigned tokens; requests without a query token pass.
        let session = Uri::from_static(
            "/bucket/key?X-Amz-Credential=ASIAKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Security-Token=secret",
        );
        assert!(!query_token_refused(&HeaderMap::new(), &session));
        let plain = Uri::from_static("/bucket/key?X-Amz-Signature=00");
        assert!(!query_token_refused(&HeaderMap::new(), &plain));
        // The access check refuses a presigned request with a header token, and a query token.
        let presigned = "/bucket/key?X-Amz-Signature=0000000000000000000000000000000000000000000000000000000000000000";
        assert!(refused(checked(&headers(SIGNED, &[CANARY]), presigned)));
        let token_query = "/bucket/key?X-Amz-Security-Token=00";
        assert!(refused(checked(&headers(SIGNED, &[]), token_query)));
    }

    #[test]
    fn session_tokens_preserved() {
        let plain = Uri::from_static("/bucket/key");
        assert!(!header_token_refused(&headers(SIGNED, &[CANARY]), &plain));
        let session = SIGNED.replace("TOKENKEY", "ASIAKEY");
        assert!(!header_token_refused(&headers(&session, &[CANARY]), &plain));
        let unsigned = UNSIGNED.replace("TOKENKEY", "ASIAKEY");
        assert!(!header_token_refused(
            &headers(&unsigned, &[CANARY]),
            &plain
        ));
        assert!(!header_token_refused(
            &headers("AWS ASIAKEY:00", &[CANARY]),
            &plain
        ));
        let query = Uri::from_static("/bucket/key?X-Amz-Security-Token=session-token");
        assert!(!query_token_refused(&headers(&session, &[]), &query));
        let presigned = Uri::from_static(
            "/bucket/key?X-Amz-Credential=ASIAKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=00",
        );
        let mut token = HeaderMap::new();
        token.insert(
            TOKEN_HEADER,
            http::HeaderValue::from_static("session-token"),
        );
        assert!(!header_token_refused(&token, &presigned));
        let legacy =
            Uri::from_static("/bucket/key?AWSAccessKeyId=ASIAKEY&Signature=00&Expires=2000000000");
        assert!(!header_token_refused(&token, &legacy));
        assert!(header_token_refused(&headers(UNSIGNED, &[CANARY]), &plain));
        assert!(header_token_refused(
            &headers("AWS TOKENKEY:00", &[CANARY]),
            &plain
        ));
    }

    #[test]
    fn tokens_never_logged() {
        let mut request = http::Request::builder()
            .uri("/bucket/key")
            .header(http::header::AUTHORIZATION, SIGNED)
            .header(TOKEN_HEADER, CANARY)
            .body(())
            .unwrap();
        assert!(format!("{request:?}").contains(CANARY));
        hide_tokens(request.headers_mut());
        let formatted = format!("{request:?}");
        assert!(!formatted.contains(CANARY), "{formatted}");
        // Signing still sees the value; only formatting hides it.
        assert!(signs_header(request.headers(), TOKEN_HEADER));
        let kept = request.headers().get(TOKEN_HEADER).unwrap();
        assert_eq!(kept.as_bytes(), CANARY.as_bytes());
        // Refusals and the admitted credential show no token either.
        let error = checked(&headers(UNSIGNED, &[CANARY]), "/bucket/key").unwrap_err();
        let token = checked(&headers(SIGNED, &[CANARY]), "/bucket/key").unwrap();
        for formatted in [
            format!("{error:?}"),
            error.to_string(),
            format!("{token:?}"),
        ] {
            assert!(!formatted.contains(CANARY), "{formatted}");
        }
    }

    /// Padded base64 of `canary-object-key-5e1b-0000-0000`.
    const OBJECT_KEY: &str = "Y2FuYXJ5LW9iamVjdC1rZXktNWUxYi0wMDAwLTAwMDA=";

    fn keyed(authorization: &str, uri: &'static str, operation: &str) -> S3Result<bool> {
        let mut headers = headers(authorization, &[]);
        headers.insert(OBJECT_KEY_HEADER, OBJECT_KEY.parse().unwrap());
        request_object_key(&headers, &Uri::from_static(uri), operation).map(|key| key.is_some())
    }

    #[test]
    fn object_key_signed() {
        let signed = "AWS4-HMAC-SHA256 Credential=KEY/20261005/us-east-1/s3/aws4_request, \
            SignedHeaders=host;x-amz-date;x-aruna-object-key, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";
        assert!(keyed(signed, "/bucket/key", "GetObject").unwrap());
        // Unsigned, presigned or on another operation, the header is refused.
        let denied = |result: S3Result<bool>| {
            result.is_err_and(|error| error.code() == &s3s::S3ErrorCode::AccessDenied)
        };
        assert!(denied(keyed(UNSIGNED, "/bucket/key", "GetObject")));
        assert!(denied(keyed(
            signed,
            "/bucket/key?X-Amz-Signature=00",
            "GetObject"
        )));
        assert!(denied(keyed(signed, "/bucket/key", "HeadObject")));
        // s3s signs no header for a name in another case or with whitespace.
        for listed in [
            "X-Aruna-Object-Key",
            " x-aruna-object-key",
            "x-aruna-object-key ",
        ] {
            let unsigned = signed.replace("x-aruna-object-key", listed);
            assert!(
                denied(keyed(&unsigned, "/bucket/key", "GetObject")),
                "{listed}"
            );
        }
        let mut headers = headers(signed, &[]);
        headers.insert(OBJECT_KEY_HEADER, "c2hvcnQ=".parse().unwrap());
        let uri = Uri::from_static("/bucket/key");
        assert!(request_object_key(&headers, &uri, "GetObject").is_err());
        // Formatting a request shows no object key once hidden.
        headers.insert(OBJECT_KEY_HEADER, OBJECT_KEY.parse().unwrap());
        hide_tokens(&mut headers);
        assert!(!format!("{headers:?}").contains(OBJECT_KEY));
    }

    #[test]
    fn strict_authorization() {
        let names = |value: &str| signs_header(&headers(value, &[]), TOKEN_HEADER);
        assert!(names(SIGNED));
        // s3s accepts tabs and repeated blanks between fields and trailing blanks.
        assert!(names(
            &SIGNED
                .replace(" Credential", "\t Credential")
                .replace(", S", ",S")
        ));
        assert!(names(&format!("{SIGNED} \t")));
        let malformed = [
            SIGNED.replace("SHA256 ", "SHA256"),
            SIGNED.replace("aws4_request,", "aws4_request ,"),
            SIGNED.replace("SignedHeaders=", "SignedHeaders ="),
            SIGNED.replace("host;", "host;;"),
            SIGNED.replace("host;", "Host;"),
            SIGNED.replace("Signature=0", "Signature=X"),
            SIGNED.replace("/s3/", "//"),
            SIGNED.replace("20261005", "2026105"),
            SIGNED.replace("us-east-1", "US-EAST-1"),
            SIGNED.replace("Credential=", "Credential=/"),
            SIGNED.replace("SignedHeaders=host;x-amz-date;x-amz-security-token, ", ""),
            SIGNED.replace(", Signature=", ", Extra=1, Signature="),
            SIGNED.replace("AWS4-HMAC-SHA256 ", "AWS4-HMAC-SHA256 Signature=00, "),
            format!("{SIGNED}, SignedHeaders=x-amz-security-token"),
            // A region that holds a decoy list, which s3s reads as part of the region.
            SIGNED.replace(
                "us-east-1/",
                "us-east-1,SignedHeaders=x-amz-security-token,/",
            ),
        ];
        for value in &malformed {
            assert!(!names(value), "{value}");
        }
        // Fields in another order are refused.
        let (credential, rest) = SIGNED.split_once(", ").unwrap();
        let (signed, signature) = rest.split_once(", ").unwrap();
        let (algorithm, credential) = credential.split_once(' ').unwrap();
        assert!(!names(&format!(
            "{algorithm} {signed}, {credential}, {signature}"
        )));
        assert!(!names(&format!(
            "{algorithm} {credential}, {signature}, {signed}"
        )));
        // Two Authorization values sign nothing, even when both are well formed.
        let mut twice = headers(SIGNED, &[]);
        twice.append(http::header::AUTHORIZATION, SIGNED.parse().unwrap());
        assert!(!signs_header(&twice, TOKEN_HEADER));
    }
}
