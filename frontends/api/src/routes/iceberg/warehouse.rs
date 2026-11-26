//! One table bucket a catalog request works in: its registration, the caller's permission checks
//! and the object reads and fenced writes every catalog change is made of.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::table_bucket::{TableBucket, TableClass, TableWrite, valid_name};
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation};
use aruna_ops_data::s3::object::list::{ListBucketInput, ListBucketOperation};
use aruna_ops_data::s3::object::put::PutObjectOperation;
use aruna_runner::driver::drive;
use bytes::Bytes;
use futures_util::TryStreamExt;
use ulid::Ulid;

use super::{Answer, IcebergError, internal};
use crate::auth::ensure_permission;
use crate::lookup::bucket_info;
use crate::mcp::data::store_stream;
use crate::server::state::ServerState;

/// One table bucket a request works in, with the caller and the registration it was admitted on.
pub(crate) struct Warehouse<'a> {
    pub(super) state: &'a ServerState,
    auth: &'a AuthContext,
    pub(super) bucket: String,
    pub(super) info: BucketInfo,
    pub(super) registration: TableBucket,
}

impl<'a> Warehouse<'a> {
    /// The table bucket `bucket`; an ordinary bucket names no warehouse.
    pub(super) async fn open(
        state: &'a ServerState,
        auth: &'a AuthContext,
        bucket: &str,
    ) -> Answer<Self> {
        let info = bucket_info(state, bucket).await?;
        let context = state.get_ctx();
        let registration = drive(ReadTableOperation::new(bucket), context.as_ref()).await;
        let Some(registration) = registration.map_err(internal)? else {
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
        let size = bytes.len() as u64;
        let body = BackendStream::new(futures_util::stream::iter([Ok::<_, std::io::Error>(
            Bytes::from(bytes),
        )]));
        let metadata = HashMap::from([(
            aruna_core::structs::storage::blob::CONTENT_TYPE_KEY.to_string(),
            "application/json".to_string(),
        )]);
        let write = self.write();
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

    /// The common prefixes directly below `prefix`, every page of them.
    pub(super) async fn children(&self, prefix: &str) -> Answer<Vec<String>> {
        let mut continuation = None;
        let mut children = Vec::new();
        loop {
            let list = ListBucketOperation::new(ListBucketInput {
                bucket: self.bucket.clone(),
                group_id: self.info.group_id,
                continuation_token: continuation.take(),
                max_keys: None,
                prefix: Some(prefix.to_string()),
                delimiter: Some("/".to_string()),
                start_after: None,
            });
            let listed = drive(list, self.state.get_ctx().as_ref()).await;
            let listed = listed.map_err(internal)?;
            let names = listed.common_prefixes.iter();
            let names = names.filter_map(|child| child.strip_prefix(prefix)?.strip_suffix('/'));
            children.extend(names.map(str::to_string));
            match listed.continuation_token {
                Some(token) => continuation = Some(token),
                None => return Ok(children),
            }
        }
    }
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
