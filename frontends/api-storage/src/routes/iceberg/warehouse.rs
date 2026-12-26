//! One table bucket a catalog request works in: its registration, the caller's permission checks
//! and the object reads and fenced writes every catalog change is made of.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::query::{GrantOwner, IcebergInput};
use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BucketInfo, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, TableBucket, TableClass, TablePointer, TableWrite, namespace_key, pointer_key,
    table_root, valid_name,
};
use aruna_ops_data::s3::bucket::commit::TableScope;
use aruna_ops_data::s3::bucket::encryption::ReadModeOperation;
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use aruna_ops_data::s3::object::list::{
    ListBucketInput, ListBucketOperation, ListContinuationToken, decode_list_token,
    encode_list_token,
};
use aruna_ops_data::s3::object::put::{PutObjectOperation, PutObjectResult};
use aruna_runner::driver::drive;
use bytes::Bytes;
use futures_util::TryStreamExt;
use http::StatusCode;
use serde::Deserialize;
use ulid::Ulid;

use super::tables::{no_namespace, pointer, table_path};
use super::{Answer, IcebergError, internal, releases};
use crate::auth::ensure_permission;
use crate::error::ServerError;
use crate::lookup::bucket_info;
use crate::routes::storage::writes::{finish_put, prepare_put, store_stream};
use crate::server::state::ServerState;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListQuery {
    pub(super) parent: Option<String>,
    pub(super) page_token: Option<String>,
    pub(super) page_size: Option<usize>,
}

impl ListQuery {
    fn position(&self, bucket: &str, prefix: &str) -> Answer<Option<ListContinuationToken>> {
        let Some(raw) = self.page_token.as_deref().filter(|token| !token.is_empty()) else {
            return Ok(None);
        };
        let invalid = || IcebergError::bad("pageToken is invalid for this listing");
        let token = decode_list_token(raw).ok_or_else(invalid)?;
        let head = BlobHeadKey::from_bytes(&token.last_key).map_err(|_| invalid())?;
        if head.bucket != bucket || !head.key.starts_with(prefix) {
            return Err(invalid());
        }
        Ok(Some(token))
    }
}

/// One table bucket a request works in, with the caller and the registration it was admitted on.
pub(crate) struct Warehouse<'a> {
    pub(super) state: &'a ServerState,
    pub(super) auth: &'a AuthContext,
    pub(super) bucket: String,
    pub(super) info: BucketInfo,
    pub(super) registration: TableBucket,
}

impl<'a> Warehouse<'a> {
    /// The table bucket `bucket`; an ordinary bucket names no warehouse. Names are checked before
    /// and rights right after, so every caller without them gets one answer for both.
    pub(super) async fn open(
        state: &'a ServerState,
        auth: &'a AuthContext,
        bucket: &str,
    ) -> Answer<Self> {
        let info = bucket_info(state, bucket).await?;
        let context = state.get_ctx();
        let registration = drive(ReadTableOperation::new(bucket), context.as_ref()).await;
        let Some(registration) = registration.map_err(internal)? else {
            // The bucket's kind stays hidden from a caller who may not read the bucket.
            let (realm, node) = (state.get_realm_id(), state.get_node_id());
            let path = bucket_permission_path(realm, info.group_id, node, bucket);
            ensure_permission(state, auth, path, Permission::READ).await?;
            return Err(IcebergError::bad(format!("{bucket} is no table bucket")));
        };
        Ok(Self {
            state,
            auth,
            bucket: bucket.to_string(),
            info,
            registration,
        })
    }

    /// Checks the caller's `permission` on `path` in the bucket, policies included.
    pub(super) async fn allow(&self, path: &str, permission: Permission) -> Answer<()> {
        let (realm, node) = (self.state.get_realm_id(), self.state.get_node_id());
        let path = object_permission_path(realm, self.info.group_id, node, &self.bucket, path);
        Ok(ensure_permission(self.state, self.auth, path, permission).await?)
    }

    /// The bucket as a catalog operation works in it, its worker reads acting with `token`.
    pub(super) fn scope(&self, token: &TokenGrant) -> TableScope {
        TableScope {
            bucket: self.bucket.clone(),
            info: self.info.clone(),
            incarnation: self.registration.incarnation,
            auth: self.auth.clone(),
            owner: GrantOwner::Caller(token.clone()),
        }
    }

    /// The catalog write of `bytes` to `key`, for an operation that runs it.
    pub(super) async fn prepare(&self, key: &str, bytes: Vec<u8>) -> Answer<PutObjectOperation> {
        let size = bytes.len() as u64;
        let body = BackendStream::new(futures_util::stream::iter([Ok::<_, std::io::Error>(
            Bytes::from(bytes),
        )]));
        let metadata = HashMap::from([(
            aruna_core::structs::storage::blob::CONTENT_TYPE_KEY.to_string(),
            "application/json".to_string(),
        )]);
        let target = (self.bucket.as_str(), key);
        let put = prepare_put(
            self.state,
            self.auth,
            &self.info,
            target,
            (body, Some(size)),
            (metadata, false),
        );
        Ok(put.await?.with_table(self.write()))
    }

    /// Records the events and usage of a write an operation ran; best effort.
    pub(super) async fn finish(&self, key: &str, stored: &PutObjectResult) {
        let target = (self.bucket.as_str(), key);
        finish_put(self.state, self.auth, &self.info, target, stored).await;
    }

    /// The catalog delete of `key` from version `head`, under the caller's restrictions.
    pub(super) fn delete(&self, key: &str, head: Ulid) -> DeleteObjectOperation {
        DeleteObjectOperation::new(DeleteObjectInput {
            bucket: self.bucket.clone(),
            key: key.to_string(),
            version_id: None,
            group_id: self.info.group_id,
            realm_id: self.state.get_realm_id(),
            node_id: self.state.get_node_id(),
            deleted_by: self.auth.user_id,
        })
        .with_head(head)
        .with_table(self.write())
        .with_restrictions(self.auth.path_restrictions.clone())
    }

    pub(super) fn write(&self) -> TableWrite {
        TableWrite {
            class: TableClass::CatalogControl,
            incarnation: self.registration.incarnation,
        }
    }

    /// The `s3://` location of `key`.
    pub(super) fn location(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.bucket)
    }

    /// The key of a location in this bucket.
    pub(super) fn key_of<'l>(&self, location: &'l str) -> Option<&'l str> {
        let rest = location.strip_prefix("s3://")?;
        rest.strip_prefix(self.bucket.as_str())?.strip_prefix('/')
    }

    /// `version` of `key`, the current one when `None`, and its bytes; `None` when it is gone.
    pub(super) async fn read(
        &self,
        key: &str,
        version: Option<Ulid>,
    ) -> Answer<Option<(Ulid, Bytes)>> {
        let read = GetObjectOperation::new(GetObjectInput {
            bucket: self.bucket.clone(),
            key: key.to_string(),
            version_id: version,
            range: None,
            group_id: self.info.group_id,
            user_identity: self.auth.user_id,
            realm_id: self.state.get_realm_id(),
            node_id: self.state.get_node_id(),
        });
        let result = match drive(read, self.state.get_ctx().as_ref()).await {
            Ok(result) => result,
            Err(
                GetObjectError::NoSuchKey
                | GetObjectError::NoSuchVersion
                | GetObjectError::DeleteMarker,
            ) => return Ok(None),
            Err(error) => return Err(internal(error)),
        };
        let version = (result.resolved_version_id.or(result.version_id))
            .ok_or_else(|| internal("the read named no version"))?;
        let chunks: Vec<Bytes> = result.blob.try_collect().await.map_err(internal)?;
        Ok(Some((version, chunks.concat().into())))
    }

    /// Stores `bytes` at `key` as a catalog write, shaped further by `shape`.
    pub(super) async fn store(
        &self,
        key: &str,
        bytes: Vec<u8>,
        shape: impl FnOnce(PutObjectOperation) -> PutObjectOperation,
    ) -> Answer<Ulid> {
        let typed = ("application/json", self.write());
        self.store_typed(key, bytes, typed, shape).await
    }

    /// Stores a new data or manifest file of a table create-only, its usage recorded.
    pub(super) async fn store_file(&self, key: &str, bytes: Vec<u8>, media: &str) -> Answer<Ulid> {
        let write = TableWrite {
            class: TableClass::DataOrMetadata,
            incarnation: self.registration.incarnation,
        };
        let create = |operation: PutObjectOperation| operation.create_only();
        self.store_typed(key, bytes, (media, write), create).await
    }

    async fn store_typed(
        &self,
        key: &str,
        bytes: Vec<u8>,
        (media, write): (&str, TableWrite),
        shape: impl FnOnce(PutObjectOperation) -> PutObjectOperation,
    ) -> Answer<Ulid> {
        let size = bytes.len() as u64;
        let body = BackendStream::new(futures_util::stream::iter([Ok::<_, std::io::Error>(
            Bytes::from(bytes),
        )]));
        let metadata = HashMap::from([(
            aruna_core::structs::storage::blob::CONTENT_TYPE_KEY.to_string(),
            media.to_string(),
        )]);
        let stored = store_stream(
            self.state,
            self.auth,
            &self.info,
            (&self.bucket, key),
            (body, Some(size)),
            (metadata, false),
            |operation| shape(operation.with_table(write)),
        );
        Ok(stored.await?.version_id)
    }

    pub(super) async fn require_namespace(&self, namespace: &str) -> Answer<()> {
        self.allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
            .await?;
        if self.read(&namespace_key(namespace), None).await?.is_none() {
            return Err(no_namespace(namespace));
        }
        Ok(())
    }

    /// The live catalog children directly below `prefix`, continuing from a storage cursor.
    pub(super) async fn children(
        &self,
        namespace: Option<&str>,
        query: ListQuery,
    ) -> Answer<(Vec<String>, Option<String>)> {
        let prefix = namespace.map_or_else(
            || TABLES_PREFIX.to_string(),
            |name| format!("{TABLES_PREFIX}{name}/"),
        );
        let mut continuation = query.position(&self.bucket, &prefix)?;
        let size = match (query.page_size, query.page_token) {
            (Some(0), _) => return Err(IcebergError::bad("pageSize must be positive")),
            (Some(size), _) => Some(size.min(ListBucketOperation::DEFAULT_MAX_KEYS)),
            (None, Some(_)) => Some(ListBucketOperation::DEFAULT_MAX_KEYS),
            (None, None) => None,
        };
        let mut children = Vec::new();
        loop {
            let list = ListBucketOperation::new(ListBucketInput {
                bucket: self.bucket.clone(),
                group_id: self.info.group_id,
                continuation_token: continuation.take(),
                max_keys: size
                    .map(|size| (size - children.len()).min(ListBucketOperation::DEFAULT_MAX_KEYS)),
                prefix: Some(prefix.clone()),
                delimiter: Some("/".to_string()),
                start_after: None,
            });
            let page = drive(list, self.state.get_ctx().as_ref())
                .await
                .map_err(internal)?;
            for child in page.common_prefixes {
                let Some(name) = child
                    .strip_prefix(&prefix)
                    .and_then(|name| name.strip_suffix('/'))
                    .filter(|name| valid_name(name))
                else {
                    continue;
                };
                let live = match namespace {
                    Some(namespace) => pointer(self, namespace, name).await?.is_some(),
                    None => self.read(&namespace_key(name), None).await?.is_some(),
                };
                if live {
                    children.push(name.to_string());
                }
            }
            let Some(token) = page.continuation_token else {
                return Ok((children, None));
            };
            if size == Some(children.len()) {
                return Ok((children, Some(encode_list_token(&token).map_err(internal)?)));
            }
            continuation = Some(token);
        }
    }
}

/// The SQL input of table `name`, `<namespace>.<table>`, at a snapshot or the one `release`
/// pinned, with the key prefix of the table incarnation the worker alone may read.
pub(crate) async fn sql_input(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    (name, snapshot_id, release): (&str, Option<i64>, Option<&str>),
) -> Result<(IcebergInput, String), ServerError> {
    let Some((namespace, table)) = name.split_once('.') else {
        return Err(IcebergError::bad("an Iceberg table is named `<namespace>.<table>`").into());
    };
    let path = format!("{TABLES_PREFIX}{namespace}/{table}");
    if !(valid_name(namespace) && valid_name(table)) {
        return Err(IcebergError::bad("the table name is not valid").into());
    }
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    warehouse.allow(&path, Permission::READ).await?;
    if release.is_some() && snapshot_id.is_some() {
        let message = "a release pins its own snapshot; name a release or a snapshot";
        return Err(IcebergError::bad(message).into());
    }
    let (pointer, snapshot_id) = match release {
        Some(label) => releases::released(&warehouse, namespace, table, label).await?,
        None => {
            let pointer = warehouse.read(&pointer_key(namespace, table), None).await?;
            let Some((_, bytes)) = pointer else {
                let missing = format!("no table {name}");
                return Err(IcebergError::missing("NoSuchTableException", missing).into());
            };
            let pointer = TablePointer::from_json(&bytes).map_err(internal)?;
            if let Some(id) = snapshot_id {
                let metadata = read_metadata(&warehouse, &pointer.metadata_location).await?;
                let exists = metadata["snapshots"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id));
                if !exists {
                    let missing = format!("no snapshot {id}");
                    return Err(IcebergError::missing("NoSuchTableException", missing).into());
                }
            }
            (pointer, snapshot_id)
        }
    };
    let input = IcebergInput {
        bucket: bucket.to_string(),
        metadata_location: pointer.metadata_location,
        snapshot_id,
    };
    Ok((input, table_root(namespace, table, &pointer.table_uuid)))
}

/// A table a job may write: its bucket, incarnation and current pointer.
pub(crate) struct JobTarget {
    pub info: BucketInfo,
    pub incarnation: u128,
    pub pointer: TablePointer,
    pub root: String,
}

/// Admits `namespace.table` of `bucket` as a job's target: WRITE on the table, and a bucket that
/// is not vault locked.
pub(crate) async fn job_target(
    state: &ServerState,
    auth: &AuthContext,
    (bucket, namespace, table): (&str, &str, &str),
) -> Result<JobTarget, ServerError> {
    if !(valid_name(namespace) && valid_name(table)) {
        return Err(IcebergError::bad("the table name is not valid").into());
    }
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    let mode = drive(ReadModeOperation::new(bucket), state.get_ctx().as_ref()).await;
    let mode = mode.map_err(|error| ServerError::InternalError(error.into()))?;
    if matches!(mode, EncryptionMode::VaultLocked) {
        return Err(ServerError::Refused(
            StatusCode::FORBIDDEN,
            "bucket_locked",
            "table jobs do not write vault locked buckets".to_string(),
        ));
    }
    let current = pointer(&warehouse, namespace, table).await?;
    let missing = || IcebergError::missing("NoSuchTableException", "no such table");
    let (_, pointer) = current.ok_or_else(missing)?;
    Ok(JobTarget {
        root: table_root(namespace, table, &pointer.table_uuid),
        incarnation: warehouse.registration.incarnation,
        info: warehouse.info,
        pointer,
    })
}

/// A single-level namespace of a request path or body.
pub(super) fn namespace_name(parts: &[String]) -> Answer<&str> {
    match parts {
        [name] if valid_name(name) => Ok(name),
        _ => Err(IcebergError::bad(
            "namespaces are one level of lowercase letters, digits and underscores",
        )),
    }
}

/// Loads the Iceberg table metadata JSON that a pointer names.
async fn read_metadata(warehouse: &Warehouse<'_>, location: &str) -> Answer<serde_json::Value> {
    let key = warehouse
        .key_of(location)
        .ok_or_else(|| internal("the table pointer names a metadata file outside the bucket"))?;
    let (_, raw) = warehouse
        .read(key, None)
        .await?
        .ok_or_else(|| internal("the table metadata file is missing"))?;
    serde_json::from_slice(&raw).map_err(internal)
}
