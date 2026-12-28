//! Serves the routes that add or remove sources of the reference versions under a key prefix.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::errors::StorageError;
use aruna_core::structs::execution::staging::SourceMapping;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, bucket_permission_path};
use aruna_ops_data::connectors::get_connector::{
    GetSourceError, GetSourceInput, GetSourceOperation,
};
use aruna_ops_data::s3::object::source::edit::{
    SourceChange, SourceEditError, SourceEditInput, SourceEditOperation, SourceEditResult,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::UnrestrictedAuth;
use crate::auth::ensure_permission;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_ops_identity::auth::request_authorization::BucketAccessOperation;

/// Version rows one call reads; `next` continues after them.
const PAGE: usize = 1000;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(add_sources))
        .routes(routes!(remove_sources))
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AddSourcesRequest {
    /// Edits only this key; omit it to edit every key under `prefix`.
    #[serde(default)]
    pub key: Option<String>,
    /// Keys under this prefix; empty for the whole bucket.
    #[serde(default)]
    pub prefix: String,
    /// The connector of the bucket's group that reads the new source.
    pub connector_id: String,
    /// Source path prefix of an existing source; empty matches every path.
    #[serde(default)]
    pub from: String,
    /// The new source's path prefix below the connector, in place of `from`.
    #[serde(default)]
    pub to: String,
    /// `next` of the previous call; omit it on the first call.
    #[serde(default)]
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct RemoveSourcesRequest {
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub prefix: String,
    /// Removes only sources read through this connector; omit it for any source.
    #[serde(default)]
    pub connector_id: Option<String>,
    /// Removes sources whose path starts with this; empty matches every path.
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SourceEditResponse {
    /// Version rows this call read.
    pub scanned: u64,
    /// Reference versions whose sources changed.
    pub changed: u64,
    /// Reference versions that kept a matching source because it is their only one.
    pub kept_last: u64,
    /// Reference versions that kept their first source, as no checksums prove the next one.
    pub kept_unproven: u64,
    /// Reference versions left alone, as the caller may not read their new source or its
    /// path is not canonical.
    pub denied: u64,
    /// Pass as `after` to continue; absent once every row was read.
    pub next: Option<String>,
}

impl From<SourceEditResult> for SourceEditResponse {
    fn from(result: SourceEditResult) -> Self {
        Self {
            scanned: result.scanned,
            changed: result.changed,
            kept_last: result.kept_last,
            kept_unproven: result.kept_unproven,
            denied: result.denied,
            next: result.next.map(hex::encode),
        }
    }
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/sources/add",
    tag = "data/storage",
    summary = "Add a source to referenced files",
    description = r#"Adds another source of the same bytes to the reference versions of one key or of every key under a prefix, such as a second mirror of a public database.

**Authentication**: realm bearer token with WRITE on the bucket and READ on each new source path
below the connector (`_sources/{connector_id}/...`). Tokens with path restrictions are refused.
A version whose new source the caller may not read, or whose new path is not canonical (empty,
`.` or `..` segments, or segments with outer spaces), stays as it is and counts in `denied`.

**Behavior**
- For each reference version, the first of its sources whose path starts with `from` gives the new
  source: the same path with `to` in place of `from`, read through `connector_id`. Versions that
  have that source already, or no matching source, stay as they are.
- All sources of a version are equal. A read tries the sources that did not fail lately first and
  moves on when one fails. A source serves only bytes it proves equal to the version: the recorded
  checksums on the whole bytes, or the version's own strong ETag. Without checksums the new
  source serves nothing, so import checksums first.
- A source whose size or checksum differs is a changed source: a current read records a new
  version from it, and a pinned version is no longer available.
- Version ids, observations and current versions stay. Nothing is read from any source.
- The edit is node-local: replicas on other nodes keep their sources.

**Limits**
- One call reads up to 1000 version rows of the bucket. Pass `next` as `after` until it is
  absent."#,
    params(("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash")),
    request_body(
        content = AddSourcesRequest,
        description = "The keys and how their new source's path follows from an existing one",
        example = json!({
            "prefix": "genomes/",
            "connector_id": "01JMPRT0123456789ABCDEFGHJ",
            "from": "genomes/",
            "to": "genomes/"
        })
    ),
    responses(
        (
            status = 200,
            description = "What one page changed",
            body = SourceEditResponse,
            example = json!({"scanned": 1000, "changed": 998, "kept_last": 0, "kept_unproven": 0, "denied": 0, "next": "0a6e6362692d72656673657131"})
        ),
        (status = 400, description = "Malformed body, invalid connector id or `after`", body = ErrorResponse),
        (status = 403, description = "No WRITE on the bucket, or a restricted token", body = ErrorResponse),
        (status = 404, description = "Bucket or connector not found on this node", body = ErrorResponse),
        (status = 409, description = "A distributed bucket, or the bucket or connector changed during the edit", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn add_sources(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<AddSourcesRequest>,
) -> ServerResult<Json<SourceEditResponse>> {
    let (auth, info) = authorize(&state, auth, &bucket).await?;
    crate::routes::iceberg::refuse_table(&state, &bucket).await?;
    let group_id = info.group_id;
    let connector_id = ulid(&request.connector_id)?;
    let input = GetSourceInput {
        group_id,
        connector_id,
    };
    let connector = match drive(GetSourceOperation::new(input), &state.get_ctx()).await {
        Ok(found) => found.connector,
        Err(GetSourceError::NotFound) => return Err(ServerError::NotFound),
        Err(error) => return Err(ServerError::InternalError(error.into())),
    };
    let mapping = SourceMapping {
        connector_id,
        from: request.from,
        to: request.to,
    };
    // The caller must be allowed to read every new source; each is checked in the edit.
    let ids = (state.get_realm_id(), group_id, state.get_node_id());
    let load = BucketAccessOperation::new(&auth, ids, &format!("_sources/{connector_id}"));
    let access = drive(load, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    let change = SourceChange::Add {
        mapping,
        connector,
        access: Arc::new(access),
    };
    let keys = (request.key, request.prefix, request.after);
    edit(&state, (bucket, info), keys, change).await
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/sources/remove",
    tag = "data/storage",
    summary = "Remove a source of referenced files",
    description = r#"Removes the sources whose path starts with `from`, of `connector_id` when given, from the reference versions of one key or of every key under a prefix.

**Authentication**: realm bearer token with WRITE on the bucket. Tokens with path restrictions are refused.

**Behavior**
- A version keeps at least one source: when every source matches, none is removed and the
  version counts in `kept_last`.
- When the source whose ETag and time the version recorded goes, the next source takes its
  place and the recorded ETag and time are dropped. Reads then rely on the recorded checksums,
  so a version without checksums keeps that source and counts in `kept_unproven`.
- The edit is node-local: replicas on other nodes keep their sources.

**Limits**
- One call reads up to 1000 version rows of the bucket. Pass `next` as `after` until it is
  absent."#,
    params(("bucket" = String, Path, description = "Bucket name as used on the S3 surface, without a leading slash")),
    request_body(
        content = RemoveSourcesRequest,
        description = "The keys and the sources to remove",
        example = json!({"prefix": "genomes/", "connector_id": "01JMPRT0123456789ABCDEFGHJ"})
    ),
    responses(
        (
            status = 200,
            description = "What one page changed",
            body = SourceEditResponse,
            example = json!({"scanned": 2, "changed": 1, "kept_last": 1, "kept_unproven": 0, "denied": 0})
        ),
        (status = 400, description = "Malformed body, invalid connector id or `after`", body = ErrorResponse),
        (status = 403, description = "No WRITE on the bucket, or a restricted token", body = ErrorResponse),
        (status = 404, description = "Bucket not found on this node", body = ErrorResponse),
        (status = 409, description = "A distributed bucket, or the bucket or connector changed during the edit", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn remove_sources(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<RemoveSourcesRequest>,
) -> ServerResult<Json<SourceEditResponse>> {
    let (_, info) = authorize(&state, auth, &bucket).await?;
    let connector_id = request.connector_id.as_deref().map(ulid).transpose()?;
    let change = SourceChange::Remove {
        connector_id,
        from: request.from,
    };
    let keys = (request.key, request.prefix, request.after);
    edit(&state, (bucket, info), keys, change).await
}

async fn edit(
    state: &ServerState,
    (bucket, info): (String, BucketInfo),
    (key, prefix, after): (Option<String>, String, Option<String>),
    change: SourceChange,
) -> ServerResult<Json<SourceEditResponse>> {
    let after = (after.as_deref())
        .map(hex::decode)
        .transpose()
        .map_err(|_| ServerError::BadRequestMessage("`after` is no `next` value".to_string()))?;
    let input = SourceEditInput {
        node_id: state.get_node_id(),
        bucket,
        expected_bucket: info.identity(),
        exact: key.is_some(),
        prefix: key.unwrap_or(prefix),
        change,
        after,
        page: PAGE,
    };
    match drive(SourceEditOperation::new(input), &state.get_ctx()).await {
        Ok(result) => Ok(Json(result.into())),
        Err(SourceEditError::Storage(StorageError::TransactionConflict)) => Err(
            ServerError::Conflict("the bucket changed during the edit; try again".to_string()),
        ),
        Err(error @ (SourceEditError::BucketChanged | SourceEditError::ConnectorChanged)) => {
            Err(ServerError::Conflict(error.to_string()))
        }
        Err(error) => Err(ServerError::InternalError(error.into())),
    }
}

/// The bucket's group after bucket WRITE; a distributed bucket refuses, as only its
/// coordinators change its rows.
async fn authorize(
    state: &ServerState,
    auth: AuthContext,
    bucket: &str,
) -> ServerResult<(AuthContext, BucketInfo)> {
    let info = match drive(
        GetBucketOperation::new(bucket.to_string()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(info) => info,
        Err(GetBucketError::NotFound) => return Err(ServerError::NotFound),
        Err(other) => return Err(ServerError::InternalError(other.into())),
    };
    let path = bucket_permission_path(
        state.get_realm_id(),
        info.group_id,
        state.get_node_id(),
        bucket,
    );
    ensure_permission(state, &auth, path, Permission::WRITE).await?;
    if info.distribution.is_some() {
        let reason = "sources of a distributed bucket cannot be edited in place";
        return Err(ServerError::Conflict(reason.to_string()));
    }
    Ok((auth, info))
}

fn ulid(value: &str) -> ServerResult<Ulid> {
    Ulid::from_string(value)
        .map_err(|_| ServerError::BadRequestMessage(format!("`{value}` is no connector id")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::distributed::{BUCKET, node_state, write};
    use aruna_core::keyspaces::{AUTH_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::{
        PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
    };
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    use aruna_core::structs::storage::blob::{BlobVersion, VersionKey};
    use aruna_ops_data::connectors::create_connector::{
        SourceConnectorInput, SourceConnectorOperation,
    };
    use std::collections::HashMap;
    use std::time::SystemTime;

    /// Adds `mirror/a.fna` to the linked file `a.fna`; with `ruled`, a request rule of the
    /// group forbids reads of that source.
    async fn add(ruled: bool) -> SourceEditResponse {
        let node = node_state().await;
        let (realm_id, node_id) = (node.state.get_realm_id(), node.state.get_node_id());
        let (user_id, group_id) = (node.owner.user_id, node.group_id);
        let connector_id = Ulid::from_bytes([30; 16]);
        let input = SourceConnectorInput {
            group_id,
            created_by: user_id,
            name: "mirror".to_string(),
            kind: SourceConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".to_string(), "mirror".to_string()),
                ("endpoint".to_string(), "https://s3.example.org".to_string()),
                ("skip_signature".to_string(), "true".to_string()),
            ]),
            secret_config: HashMap::new(),
        };
        let create = SourceConnectorOperation::with_id(input, connector_id);
        drive(create, &node.state.get_ctx()).await.unwrap();
        let binding = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::Http,
                public_config: HashMap::new(),
                source_path: "genomes/a.fna".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(Ulid::from_bytes([31; 16])),
            mirrors: Vec::new(),
        };
        let metadata = SourceMetadata {
            content_length: 4,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        };
        let at = SystemTime::UNIX_EPOCH;
        let version = BlobVersion::reference(binding, metadata, at, user_id, at);
        let key = VersionKey::new(BUCKET, "a.fna", Ulid::from_bytes([3; 16]));
        let (key, row) = (key.to_bytes().unwrap(), version.to_bytes().unwrap());
        write(&node.state, BLOB_VERSIONS_KEYSPACE, key, row).await;
        if ruled {
            let mut document =
                GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
            let sources = bucket_permission_path(
                realm_id,
                group_id,
                node_id,
                &format!("_sources/{connector_id}"),
            );
            document.policies.push(RequestPolicy {
                policy_id: Ulid::from_bytes([7; 16]),
                name: "no-mirror".to_string(),
                kind: PolicyKind::Deny,
                when: None,
                expression: format!("path == '{sources}/mirror/a.fna'"),
                enabled: true,
            });
            let actor = Actor {
                node_id,
                user_id,
                realm_id,
            };
            let row = document.to_bytes(&actor).unwrap();
            write(
                &node.state,
                AUTH_KEYSPACE,
                group_id.to_bytes().to_vec(),
                row,
            )
            .await;
        }
        let request = AddSourcesRequest {
            key: None,
            prefix: String::new(),
            connector_id: connector_id.to_string(),
            from: "genomes/".to_string(),
            to: "mirror/".to_string(),
            after: None,
        };
        let (state, auth) = (
            State(node.state.clone()),
            UnrestrictedAuth(node.owner.clone()),
        );
        let added = add_sources(state, auth, Path(BUCKET.to_string()), JsonBody(request)).await;
        added.unwrap().0
    }

    #[tokio::test]
    async fn rules_guard_sources() {
        // A request rule refuses a source here as it does when the file is linked first.
        let open = add(false).await;
        assert_eq!((open.scanned, open.changed, open.denied), (1, 1, 0));
        let ruled = add(true).await;
        assert_eq!((ruled.scanned, ruled.changed, ruled.denied), (1, 0, 1));
    }
}
