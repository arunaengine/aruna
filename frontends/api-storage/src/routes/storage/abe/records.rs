//! Exposes recipient-only grants and current-holder issuance proposals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{abe_error, drive_key, key_error, parameter_view};
use crate::auth::RealmAuth;
use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::abe::AbeError;
use aruna_core::structs::storage::abe_access::{
    GrantContext, KeyGrant, KeyIssuer, KeyRequest, KeyScope, MAX_REQUESTS,
};
use aruna_ops_data::transfer::abe_rekey::RekeyOperation;
use aruna_ops_identity::abe::member::MemberKeysOperation;
use aruna_ops_identity::abe::reissue::ReissueOperation;
use aruna_ops_identity::abe::{KeyAction, KeyResult};
use aruna_ops_identity::auth::epoch_due::EpochDueOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub(super) fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(request_key, open_requests))
        .routes(routes!(publish_grant))
        .routes(routes!(own_grants))
        .routes(routes!(raise_epoch))
        .routes(routes!(rekey_subtree))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ScopeView {
    Exact(String),
    Subtree(String),
    /// The current files under a prefix, each named exactly; later files are not covered.
    Writes(String),
}
#[derive(Deserialize, ToSchema)]
pub struct RequestBody {
    pub scope: ScopeView,
}
#[derive(Deserialize, ToSchema)]
pub struct GrantBody {
    pub context: String,
    pub enc: String,
    pub ciphertext: String,
}
#[derive(Serialize, ToSchema)]
pub struct RecordView {
    pub fields: Value,
    pub record: String,
    pub aad: Option<String>,
}
#[derive(Serialize, ToSchema)]
pub struct RecordList {
    pub next_cursor: Option<String>,
    pub records: Vec<RecordView>,
}
#[derive(Serialize, ToSchema)]
pub struct EpochView {
    pub epoch: u64,
}
#[derive(Deserialize, ToSchema)]
pub struct RekeyBody {
    pub prefix: String,
}
#[derive(Serialize, ToSchema)]
pub struct RekeyView {
    pub prefix: String,
    pub epoch: u64,
    pub rekeyed: u64,
    pub done: bool,
}
#[derive(Deserialize)]
pub struct PageQuery {
    pub cursor: Option<String>,
}
impl PageQuery {
    fn decode(self) -> ServerResult<Option<Vec<u8>>> {
        self.cursor
            .map(|v| match STANDARD.decode(v) {
                Ok(bytes) if bytes.len() == 80 => Ok(bytes),
                _ => Err(ServerError::BadRequest),
            })
            .transpose()
    }
}
/// A bucket and member whose key request could not be opened; granting again retries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct KeyRequestFailure {
    pub bucket: String,
    pub user_id: String,
}

/// The key requests a member grant opened, the pairs that failed, and whether all were opened.
#[derive(Debug, Default)]
pub struct MemberKeyRequests {
    pub opened: Vec<String>,
    pub failed: Vec<KeyRequestFailure>,
    pub complete: bool,
}

impl MemberKeyRequests {
    /// The outcome of a change that opens no key request.
    pub fn none() -> Self {
        Self {
            complete: true,
            ..Self::default()
        }
    }
}

#[utoipa::path(post, path = "/data/buckets/{bucket}/abe/requests", tag = "data/blobs",
    summary = "Request a scoped key",
    description = r#"Creates or repeats the caller's scoped key request.

**Authentication**: A realm bearer token; the scope must be covered by current READ authority.

**Behavior**
- An unlocked or node-managed bucket issues the grant at once (`200`), after a due epoch raise.
- Otherwise the deduplicated open request is returned (`202`); repeating it returns its state.
- Repeating an issued request returns its current grant (`200`).
- A recipient holds at most 64 current grants per bucket; a new grant past that returns `413`.
- At most 64 open requests per recipient and bucket; a new one past that returns `413`.
- A scope that cannot be a continuing key returns `422` `scope_unsupported`; the kind `writes`
  with a prefix then asks for enumerated grants of the current files there the caller may read.
- `writes` gives one grant per epoch of those files, never for later files, and returns
  `{ "request_ids": [...] }`: `200` when all are issued, `202` while some wait for a holder.
- More than 62 readable files under the prefix return `413` `enumeration_limit` with the count.
- Binary fields use padded base64; request ids use ULIDs."#, params(("bucket" = String, Path, description = "Node-local S3 bucket name")),
    request_body(content = RequestBody, example = json!({"scope":{"kind":"subtree","value":"foo/"}})),
    responses((status = 200, body = RecordView, description = "Node-issued grant", example = json!({"fields":{},"record":"AA==","aad":"AA=="})),
        (status = 202, body = RecordView, description = "Open request, waiting for an issuer or vault key", example = json!({"fields":{},"record":"AA==","aad":null})),
        (status = 400, body = ErrorResponse, description = "Malformed body, or invalid scope"),
        (status = 403, body = ErrorResponse, description = "READ refused"), (status = 404, body = ErrorResponse, description = "Bucket missing"),
        (status = 409, body = ErrorResponse, description = "Stale request"), (status = 413, body = ErrorResponse, description = "Request limit"),
        (status = 422, body = ErrorResponse, description = "Scope or CEL policy cannot be compiled"),
        (status = 503, body = ErrorResponse, description = "A due epoch raise or storage failed; retry")), security(("bearer_auth" = [])))]
pub async fn request_key(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    JsonBody(body): JsonBody<RequestBody>,
) -> ServerResult<(StatusCode, Json<RecordView>)> {
    let scope = match body.scope {
        ScopeView::Exact(v) => KeyScope::Exact(v),
        ScopeView::Subtree(v) => KeyScope::Subtree(v),
        ScopeView::Writes(prefix) => return request_writes(&state, auth, bucket, prefix).await,
    };
    scope.validate().map_err(|_| ServerError::BadRequest)?;
    match execute(&state, auth, bucket, KeyAction::Request(scope)).await? {
        KeyResult::Grant(g) => Ok((StatusCode::OK, Json(grant_view(g)?))),
        KeyResult::Request(r) => {
            let view = RecordView {
                fields: request_fields(&r)?,
                record: STANDARD.encode(r.to_bytes().map_err(abe_error)?),
                aad: None,
            };
            Ok((StatusCode::ACCEPTED, Json(view)))
        }
        _ => Err(unexpected()),
    }
}

#[utoipa::path(get, path = "/data/buckets/{bucket}/abe/requests", tag = "data/blobs",
    summary = "List open key requests",
    description = r#"Lists open requests a current bucket key holder can issue.

**Authentication**: An unrestricted realm bearer token of a current key holder.

**Behavior**
- The first page raises a due epoch first.
- Each `record` is the grant context to echo in the grant submission; `aad` is its associated data.
- At most 64 records per page; pass `next_cursor` as `cursor` for the next page."#,
    params(("bucket" = String, Path, description = "Node-local S3 bucket name"),("cursor" = Option<String>, Query, description = "Opaque next_cursor from the previous page")),
    responses((status = 200, body = RecordList, description = "Bounded open requests", example = json!({"records":[],"next_cursor":null})),
        (status = 403, body = ErrorResponse, description = "Caller is no current key holder"),
        (status = 404, body = ErrorResponse, description = "Bucket missing"),
        (status = 503, body = ErrorResponse, description = "A due epoch raise or storage failed; retry")), security(("bearer_auth" = [])))]
pub async fn open_requests(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
    Query(page): Query<PageQuery>,
) -> ServerResult<Json<RecordList>> {
    // A holder opening the list is an issuance run: a due raise happens before listing.
    if page.cursor.is_none() {
        epoch_run(&state, &auth, &bucket, false).await?;
    }
    let issuer = KeyIssuer::User(auth.user_id);
    let KeyResult::Requests(requests, next) =
        execute(&state, auth, bucket, KeyAction::Open(page.decode()?)).await?
    else {
        return Err(unexpected());
    };
    let records = requests
        .into_iter()
        .map(|r| proposal_view(r, issuer.clone()))
        .collect::<ServerResult<_>>()?;
    Ok(Json(RecordList {
        records,
        next_cursor: next.map(|v| STANDARD.encode(v)),
    }))
}

#[utoipa::path(post, path = "/data/buckets/{bucket}/abe/requests/{request_id}/grant", tag = "data/blobs",
    summary = "Submit a scoped key grant",
    description = r#"Admits a recipient-sealed key from a current bucket key holder.

**Authentication**: An unrestricted realm bearer token of a current key holder.

**Behavior**
- A due epoch raise happens first; a grant for the older epoch then returns `409`.
- `context` echoes the listed `record`; issuer, recipient, scope, parameters and epoch are rechecked.
- Repeating an admitted submission returns the stored grant.
- A recipient holds at most 64 current grants per bucket; a new grant past that returns `413`."#,
    params(("bucket" = String, Path, description = "Node-local S3 bucket name"),("request_id" = String, Path, description = "Key request ULID")),
    request_body(content = GrantBody, example = json!({"context":"AA==","enc":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"AAAAAAAAAAAAAAAAAAAAAA=="})),
    responses((status = 200, body = RecordView, description = "Admitted grant", example = json!({"fields":{},"record":"AA==","aad":"AA=="})),
        (status = 400, body = ErrorResponse, description = "Malformed body, or invalid encoding"),
        (status = 403, body = ErrorResponse, description = "Caller is no current issuer"), (status = 404, body = ErrorResponse, description = "Request missing"),
        (status = 409, body = ErrorResponse, description = "Stale binding"), (status = 413, body = ErrorResponse, description = "Grant too large or grant limit"),
        (status = 422, body = ErrorResponse, description = "Scope or CEL policy cannot be compiled"),
        (status = 503, body = ErrorResponse, description = "A due epoch raise or storage failed; retry")), security(("bearer_auth" = [])))]
pub async fn publish_grant(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path((bucket, request)): Path<(String, String)>,
    JsonBody(body): JsonBody<GrantBody>,
) -> ServerResult<Json<RecordView>> {
    if body.context.len() > 128 * 1024 || body.ciphertext.len() > 128 * 1024 {
        return Err(ServerError::PayloadTooLarge("grant limit".into()));
    }
    let decode = |v: &str| STANDARD.decode(v).map_err(|_| ServerError::BadRequest);
    let context: GrantContext =
        postcard::from_bytes(&decode(&body.context)?).map_err(|_| ServerError::BadRequest)?;
    if context.request.request_id.to_string() != request || context.request.bucket != bucket {
        return Err(abe_error(AbeError::Stale));
    }
    let grant = KeyGrant {
        context,
        enc: decode(&body.enc)?
            .try_into()
            .map_err(|_| ServerError::BadRequest)?,
        ciphertext: decode(&body.ciphertext)?,
    };
    grant.to_bytes().map_err(abe_error)?;
    // A holder's grant is an issuance run: a due raise happens first and makes older grants stale.
    epoch_run(&state, &auth, &bucket, false).await?;
    match execute(&state, auth, bucket, KeyAction::Publish(grant)).await? {
        KeyResult::Grant(g) => Ok(Json(grant_view(g)?)),
        _ => Err(unexpected()),
    }
}

#[utoipa::path(get, path = "/data/buckets/{bucket}/abe/grants", tag = "data/blobs",
    summary = "List own scoped grants",
    description = r#"Returns a bounded page of the caller's admitted sealed keys.

**Authentication**: An unrestricted realm bearer token; only the recipient's grants are returned.

**Behavior**
- Grants for a replaced recipient key or lost READ scope are deleted, not returned.
- At most 64 records per page; pass `next_cursor` as `cursor` for the next page."#,
    params(("bucket" = String, Path, description = "Node-local S3 bucket name"),("cursor" = Option<String>, Query, description = "Opaque next_cursor from the previous page")),
    responses((status = 200, body = RecordList, description = "Own admitted grants", example = json!({"records":[],"next_cursor":null})),
        (status = 403, body = ErrorResponse, description = "Restricted token"),
        (status = 404, body = ErrorResponse, description = "Bucket missing")), security(("bearer_auth" = [])))]
pub async fn own_grants(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
    Query(page): Query<PageQuery>,
) -> ServerResult<Json<RecordList>> {
    let KeyResult::Grants(grants, next) =
        execute(&state, auth, bucket, KeyAction::Grants(page.decode()?)).await?
    else {
        return Err(unexpected());
    };
    let records = grants
        .into_iter()
        .map(grant_view)
        .collect::<ServerResult<_>>()?;
    Ok(Json(RecordList {
        records,
        next_cursor: next.map(|v| STANDARD.encode(v)),
    }))
}

#[utoipa::path(post, path = "/data/buckets/{bucket}/abe/epoch", tag = "data/blobs",
    summary = "Raise the encryption epoch",
    description = r#"Raises the bucket epoch now, so keys issued before it open no later envelope.

**Authentication**: An unrestricted realm bearer token of a current key holder.

**Behavior**
- New writes carry the new epoch; existing objects, envelopes and grants stay unchanged.
- Remaining readers and token credentials get new key requests for the new epoch, in pages.
- The node issues them at once while it can; otherwise holders issue them as usual.
- A raise that was due after a lost READ scope is consumed by this one."#,
    params(("bucket" = String, Path, description = "Node-local S3 bucket name")),
    responses((status = 200, body = EpochView, description = "The new epoch", example = json!({"epoch":2})),
        (status = 403, body = ErrorResponse, description = "Caller is no current key holder"),
        (status = 404, body = ErrorResponse, description = "Bucket missing or not encrypted"), (status = 503, body = ErrorResponse, description = "A concurrent change or busy storage; retry")),
    security(("bearer_auth" = [])))]
pub async fn raise_epoch(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
) -> ServerResult<Json<EpochView>> {
    let epoch = epoch_run(&state, &auth, &bucket, true).await?;
    Ok(Json(EpochView { epoch }))
}

#[utoipa::path(post, path = "/data/buckets/{bucket}/abe/rekey", tag = "data/blobs",
    summary = "Re-key a subtree",
    description = r#"Gives every object version under a prefix a new object key and envelope.

**Authentication**: An unrestricted realm bearer token of a current key holder.

**Behavior**
- A due epoch raise happens first; new envelopes carry the resulting epoch.
- Each call re-keys at most 64 versions and saves its place; repeat the call until `done`.
- Archive grants and envelopes are rewritten; payload blocks are not.
- Versions outside the prefix and copies that still need the old key stay unchanged.
- A raise or removal during the walk starts it again, so `done` covers it.
- A copy into the prefix during the walk starts it again too.
- A version whose content or format is still pending saves the place before it and returns 409
  `rekey_pending`; repeat the call later.
- One prefix per bucket: the first call claims it before changing any version.
- The node needs the bucket key: `node_managed`, or unlocked on this node."#,
    params(("bucket" = String, Path, description = "Node-local S3 bucket name")),
    request_body(content = RekeyBody, example = json!({"prefix":"foo/"})),
    responses((status = 200, body = RekeyView, description = "Pass progress", example = json!({"prefix":"foo/","epoch":3,"rekeyed":64,"done":false})),
        (status = 400, body = ErrorResponse, description = "Malformed body, or prefix is not empty and does not end in a slash"),
        (status = 403, body = ErrorResponse, description = "Caller is no current key holder"),
        (status = 404, body = ErrorResponse, description = "Bucket missing or not encrypted"),
        (status = 409, body = ErrorResponse, description = "Another prefix is being re-keyed, a version is still pending, or the bucket key is locked here"),
        (status = 503, body = ErrorResponse, description = "A concurrent change or busy storage; retry")),
    security(("bearer_auth" = [])))]
pub async fn rekey_subtree(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
    JsonBody(body): JsonBody<RekeyBody>,
) -> ServerResult<Json<RekeyView>> {
    let scope = KeyScope::Subtree(body.prefix.clone());
    scope.validate().map_err(|_| ServerError::BadRequest)?;
    raise_run(&state, &auth, &bucket, KeyAction::Rekey).await?;
    let context = state.get_ctx();
    let origin = (context.net_handle.as_ref()).map(|net| (*net.realm_id(), net.node_id()));
    let now = std::time::SystemTime::now();
    let operation = RekeyOperation::new(&bucket, &body.prefix, MAX_REQUESTS, origin, now);
    let (progress, done) = drive(operation, &context).await.map_err(key_error)?;
    Ok(Json(RekeyView {
        prefix: progress.prefix,
        epoch: progress.epoch,
        rekeyed: progress.rekeyed,
        done,
    }))
}

/// Opens key requests for members in the group's encrypted buckets; the membership change holds
/// whatever fails, and the failed pairs are named so the caller can retry them.
pub async fn member_requests(
    state: &ServerState,
    auth: &AuthContext,
    group_id: Ulid,
    members: Vec<aruna_core::user::id::UserId>,
) -> MemberKeyRequests {
    let now = aruna_clock::unix_timestamp_millis();
    let node = state.get_node_id();
    let operation = MemberKeysOperation::new(auth.clone(), node, group_id, members, now);
    match drive(operation, &state.get_ctx()).await {
        Ok(keys) => MemberKeyRequests {
            opened: keys.opened.iter().map(Ulid::to_string).collect(),
            complete: keys.failed.is_empty(),
            failed: (keys.failed.into_iter())
                .map(|(bucket, member)| KeyRequestFailure {
                    bucket,
                    user_id: member.to_string(),
                })
                .collect(),
        },
        Err(error) => {
            tracing::warn!(event = "abe.member_requests.failed", error = %error);
            MemberKeyRequests::default()
        }
    }
}
/// Raises the node managed buckets of a group, or of every group without one, after the change
/// that lost a READ scope marked them due in its transaction.
pub async fn epoch_due(state: &ServerState, auth: &AuthContext, group_id: Option<Ulid>) {
    let now = aruna_clock::unix_timestamp_millis();
    let managed = match drive(EpochDueOperation::new(group_id, now), &state.get_ctx()).await {
        Ok(managed) => managed,
        Err(error) => {
            tracing::warn!(event = "abe.epoch_due.failed", error = %error);
            return;
        }
    };
    for bucket in managed {
        if let Err(error) = epoch_run(state, auth, &bucket, false).await {
            tracing::warn!(event = "abe.epoch_raise.failed", error = %error);
        }
    }
}
/// Raises the epoch when instant or due, then reopens requests page by page until done.
pub async fn epoch_run(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    instant: bool,
) -> ServerResult<u64> {
    raise_run(state, auth, bucket, KeyAction::Epoch { instant }).await
}

/// Opens enumerated grants for the readable current files under `prefix`; `200` once all are
/// issued, else `202` with the open request ids.
async fn request_writes(
    state: &ServerState,
    auth: AuthContext,
    bucket: String,
    prefix: String,
) -> ServerResult<(StatusCode, Json<RecordView>)> {
    let scope = KeyScope::Subtree(prefix.clone());
    scope.validate().map_err(|_| ServerError::BadRequest)?;
    let KeyResult::Opened(ids) = execute(state, auth, bucket, KeyAction::Writes(prefix)).await?
    else {
        return Err(unexpected());
    };
    let status = match ids.is_empty() {
        true => StatusCode::OK,
        false => StatusCode::ACCEPTED,
    };
    let ids: Vec<String> = ids.iter().map(Ulid::to_string).collect();
    let view = RecordView {
        fields: json!({"request_ids":ids}),
        record: String::new(),
        aad: None,
    };
    Ok((status, Json(view)))
}
/// Runs a raise action, then reopens requests page by page until done.
async fn raise_run(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    action: KeyAction,
) -> ServerResult<u64> {
    let KeyResult::Epoch(epoch) = execute(state, auth.clone(), bucket.into(), action).await? else {
        return Err(unexpected());
    };
    let node = state.get_node_id();
    for _ in 0..100_000 {
        let now = aruna_clock::unix_timestamp_millis();
        let page = ReissueOperation::new(bucket.into(), auth.clone(), node, now, MAX_REQUESTS);
        match drive(page, &state.get_ctx()).await {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                tracing::warn!(event = "abe.reissue.failed", error = %error);
                break;
            }
        }
    }
    Ok(epoch)
}
async fn execute(
    state: &ServerState,
    auth: AuthContext,
    bucket: String,
    action: KeyAction,
) -> ServerResult<KeyResult> {
    drive_key(bucket, auth, state.get_node_id(), action, &state.get_ctx())
        .await
        .map_err(key_error)
}
fn proposal_view(request: KeyRequest, issuer: KeyIssuer) -> ServerResult<RecordView> {
    let mut fields = request_fields(&request)?;
    fields["issuer"] = issuer_view(&issuer);
    let context = GrantContext { request, issuer };
    let record = postcard::to_allocvec(&context).map_err(|_| ServerError::BadRequest)?;
    Ok(RecordView {
        fields,
        record: STANDARD.encode(record),
        aad: Some(STANDARD.encode(context.bytes().map_err(abe_error)?)),
    })
}
fn grant_view(grant: KeyGrant) -> ServerResult<RecordView> {
    let fields = json!({"request":request_fields(&grant.context.request)?,
        "issuer":issuer_view(&grant.context.issuer),
        "enc":STANDARD.encode(grant.enc),"ciphertext":STANDARD.encode(&grant.ciphertext)});
    Ok(RecordView {
        fields,
        record: STANDARD.encode(grant.to_bytes().map_err(abe_error)?),
        aad: Some(STANDARD.encode(grant.context.bytes().map_err(abe_error)?)),
    })
}
fn issuer_view(issuer: &KeyIssuer) -> Value {
    match issuer {
        KeyIssuer::User(user) => json!({"kind":"user","id":user.to_string()}),
        KeyIssuer::Node(node) => json!({"kind":"node","id":node.to_string()}),
    }
}
fn request_fields(r: &KeyRequest) -> ServerResult<Value> {
    let scope = match &r.scope {
        KeyScope::Exact(value) => json!({"kind":"exact","value":value}),
        KeyScope::Subtree(value) => json!({"kind":"subtree","value":value}),
        KeyScope::Writes(writes) => {
            let value: Vec<_> = (writes.iter())
                .map(|(key, id)| json!({"key":key,"write_id":id.to_string()}))
                .collect();
            json!({"kind":"writes","value":value})
        }
    };
    let epoch = r.epochs.first().copied().unwrap_or_default();
    Ok(
        json!({"request_id":r.request_id.to_string(),"requesting_user":r.requesting_user.to_string(),
        "recipient_user":r.recipient_user.to_string(),"recipient_record":r.recipient_record.map(|v|v.to_string()),
        "recipient_public":r.recipient_public.map(|v|STANDARD.encode(v)),
        "recipient_fingerprint":r.recipient_fingerprint.map(|v|STANDARD.encode(v)),
        "bucket":r.bucket,"parameters":parameter_view(&r.parameters, epoch)?,"scope":scope,
        "epochs":r.epochs,"credential_id":r.credential_id,"restrictions":r.restrictions,
        "revisions":r.revisions.iter().map(|v|STANDARD.encode(v)).collect::<Vec<_>>(),
        "created_at_ms":r.created_at_ms}),
    )
}
fn unexpected() -> ServerError {
    ServerError::InternalError("unexpected encryption result".into())
}
