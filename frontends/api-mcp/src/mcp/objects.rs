//! MCP tools that delete, copy and move one object with the operations the S3 surface uses: the
//! same permission paths, bucket guards, path restrictions and live replication.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::data::{map_get_error, object_error, validate_key};
use super::{
    McpServer, authorize_tool, bad_request, explained, internal_error, request_auth, server_error,
    tool_extras,
};
use crate::error::ServerError;
use crate::routes::relay::{node_directed, rest_target};
use crate::routes::staging::queue_live_replication;
use crate::routes::storage::writes::put_server_error;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_ops_data::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use aruna_ops_data::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation,
};
use aruna_ops_data::transfer::copy::{
    CopyObjectError, CopyObjectInput, CopyObjectOperation, CopyReferences, CopySourceConditions,
};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_runner::driver::{drive, drive_retry, node_routing};
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct DeleteInput {
    /// Bucket name as `list_buckets` reports it, without an `s3://` prefix or a key.
    pub bucket: String,
    /// Object key inside the bucket, relative, with no leading slash; `list_objects` lists them.
    pub key: String,
    /// Optional `node_id` from `list_buckets` that holds the bucket; found by name when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CopyInput {
    /// Bucket of the object to copy; an ordinary bucket on the destination bucket's node.
    pub source_bucket: String,
    /// Key of the object to copy, relative, with no leading slash.
    pub source_key: String,
    /// Optional exact version of the source to copy, as `list_objects` or `stat_object` report
    /// it; the latest version when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_version_id: Option<String>,
    /// Destination bucket, an ordinary bucket the caller may write to.
    pub dest_bucket: String,
    /// Destination key, relative, with no leading slash; an existing key gets a new version.
    pub dest_key: String,
    /// Optional `node_id` from `list_buckets` that holds the destination bucket; found by name
    /// when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

/// What a delete left: a delete marker as the key's newest version.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct DeletedObject {
    pub bucket: String,
    pub key: String,
    /// The version the delete wrote.
    pub version_id: String,
    pub delete_marker: bool,
    /// The node that answered the call.
    pub node_id: String,
}

/// The new version a copy wrote.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CopiedObject {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub size: u64,
    /// The source version that was copied.
    pub source_version_id: Option<String>,
    /// The node that answered the call.
    pub node_id: String,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct MovedObject {
    pub copied: CopiedObject,
    pub deleted: DeletedObject,
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::object_router()
}

#[tool_router(router = object_router)]
impl McpServer {
    #[tool(
        description = "Delete one object: a delete marker becomes the key's newest version, so list_objects no longer shows it while earlier versions stay until the bucket's lifecycle removes them. Needs WRITE on the object. Offered directories and table buckets refuse it. Answers the delete marker's version_id.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false
        )
    )]
    pub async fn delete_object(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<DeleteInput>,
    ) -> Result<Json<DeletedObject>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, &input.key);
        if let Some(node_id) = node.await? {
            let forwarded = self.forward(&parts, node_id, "delete_object", &input);
            return Ok(Json(forwarded.await?));
        }
        validate_key(&input.key)?;
        let info = self.writable(&input.bucket).await?;
        // In a distributed bucket the coordinator of the key's range writes its delete marker.
        let target = rest_target(&self.state, &info, &input.key, &parts.headers).await;
        if let Some(target) = target.map_err(server_error)? {
            if node_directed(&self.state, &parts.headers).map_err(server_error)? {
                return Err(explained(
                    ServerError::ServiceUnavailable,
                    "the key's coordinator moved meanwhile; retry",
                ));
            }
            let forwarded = self.forward(&parts, target.node_id, "delete_object", &input);
            return Ok(Json(forwarded.await?));
        }
        let extras = tool_extras("delete_object", &input)?;
        let place = (&info, input.bucket.as_str(), input.key.as_str());
        self.object_allowed(&auth, place, (Permission::WRITE, "write"), extras)
            .await?;
        let deleted = self.delete_here(&auth, place, None).await;
        Ok(Json(deleted.map_err(delete_error)?))
    }

    #[tool(
        description = "Copy one object, or one exact version of it, to a key of an ordinary bucket on the same node; an existing destination key gets a new version. Needs READ on the source and WRITE on the destination. Distributed buckets, buckets on different nodes and offered directories are refused; copy those through the S3 surface. Answers the new version_id and size.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false
        )
    )]
    pub async fn copy_object(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<CopyInput>,
    ) -> Result<Json<CopiedObject>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.dest_bucket, named, &input.dest_key);
        if let Some(node_id) = node.await? {
            let forwarded = self.forward(&parts, node_id, "copy_object", &input);
            return Ok(Json(forwarded.await?));
        }
        let extras = tool_extras("copy_object", &input)?;
        let (source, dest) = self.copy_places(&auth, &input, extras).await?;
        Ok(Json(self.copy_here(&auth, &input, (&source, &dest)).await?))
    }

    #[tool(
        description = "Move one object to a key of an ordinary bucket on the same node: copy it, then delete the source key with a delete marker. Needs READ and WRITE on the source and WRITE on the destination. Distributed buckets, buckets on different nodes and offered directories are refused. The destination must differ from the source, and source_version_id must be omitted: a move takes the latest version. The source key is deleted only while its newest version is still the one copied. When the head of the source changed meanwhile or the delete fails, the delete is skipped and the error names the copy, which stays.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false
        )
    )]
    pub async fn move_object(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<CopyInput>,
    ) -> Result<Json<MovedObject>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.dest_bucket, named, &input.dest_key);
        if let Some(node_id) = node.await? {
            let forwarded = self.forward(&parts, node_id, "move_object", &input);
            return Ok(Json(forwarded.await?));
        }
        if input.source_version_id.is_some() {
            return Err(bad_request(
                "a move takes the latest version of the source; omit source_version_id, or use \
                 copy_object for an exact version",
            ));
        }
        if input.source_bucket == input.dest_bucket && input.source_key == input.dest_key {
            return Err(bad_request(
                "the source and destination are the same object, and moving an object onto \
                 itself would hide it; give another dest_bucket or dest_key",
            ));
        }
        let extras = tool_extras("move_object", &input)?;
        let (source, dest) = self.copy_places(&auth, &input, extras.clone()).await?;
        self.writable(&input.source_bucket).await?;
        let place = (
            &source,
            input.source_bucket.as_str(),
            input.source_key.as_str(),
        );
        self.object_allowed(&auth, place, (Permission::WRITE, "write"), extras)
            .await?;
        let copied = self.copy_here(&auth, &input, (&source, &dest)).await?;
        let deleted = self.delete_source(&auth, place, &copied).await?;
        Ok(Json(MovedObject { copied, deleted }))
    }
}

impl McpServer {
    /// The bucket, once its guard lets writes in: no offered directory, no table bucket.
    async fn writable(&self, bucket: &str) -> Result<BucketInfo, CallToolResult> {
        let guard = drive(BucketGuardOperation::new(bucket), &self.state.get_ctx()).await;
        guard.map_err(guard_error)?;
        self.bucket_info(bucket).await
    }

    pub(super) async fn object_allowed(
        &self,
        auth: &AuthContext,
        (info, bucket, key): (&BucketInfo, &str, &str),
        (permission, action): (Permission, &str),
        extras: PolicyRequestExtras,
    ) -> Result<(), CallToolResult> {
        let (realm_id, node_id) = (self.state.get_realm_id(), self.state.get_node_id());
        let path = object_permission_path(realm_id, info.group_id, node_id, bucket, key);
        authorize_tool(&self.state, auth, path, permission, extras)
            .await
            .map_err(|error| object_error(error, action))
    }

    /// The source and destination bucket of a copy on this node, with the caller admitted.
    async fn copy_places(
        &self,
        auth: &AuthContext,
        input: &CopyInput,
        extras: PolicyRequestExtras,
    ) -> Result<(BucketInfo, BucketInfo), CallToolResult> {
        validate_key(&input.source_key)?;
        validate_key(&input.dest_key)?;
        let dest = self.writable(&input.dest_bucket).await?;
        let source = self.bucket_info(&input.source_bucket).await.map_err(|_| {
            explained(
                ServerError::NotFound,
                "the source bucket is not on the destination bucket's node; copy across nodes \
                 through the S3 surface",
            )
        })?;
        if source.distribution.is_some() || dest.distribution.is_some() {
            return Err(bad_request(
                "this tool copies between ordinary buckets only; copy within a distributed \
                 bucket through the S3 surface",
            ));
        }
        let read = (
            &source,
            input.source_bucket.as_str(),
            input.source_key.as_str(),
        );
        self.object_allowed(auth, read, (Permission::READ, "read"), extras.clone())
            .await?;
        let write = (&dest, input.dest_bucket.as_str(), input.dest_key.as_str());
        self.object_allowed(auth, write, (Permission::WRITE, "write"), extras)
            .await?;
        Ok((source, dest))
    }

    /// Writes a delete marker for `key` on this node, with `head` only while that version is
    /// the key's newest, and queues its replication.
    async fn delete_here(
        &self,
        auth: &AuthContext,
        (info, bucket, key): (&BucketInfo, &str, &str),
        head: Option<Ulid>,
    ) -> Result<DeletedObject, DeleteObjectError> {
        let input = DeleteObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: None,
            group_id: info.group_id,
            realm_id: self.state.get_realm_id(),
            node_id: self.state.get_node_id(),
            deleted_by: auth.user_id,
        };
        let restrictions = auth.path_restrictions.clone();
        let build = || {
            let delete =
                DeleteObjectOperation::new(input.clone()).with_restrictions(restrictions.clone());
            match head {
                Some(head) => delete.with_head(head),
                None => delete,
            }
        };
        let context = self.state.get_ctx();
        let result = drive_retry(build, &context, key.as_bytes()).await?;
        let (bucket, key) = (bucket.to_string(), key.to_string());
        let marker = result.delete_marker;
        let (version_id, queued) = (result.version_id, (bucket.clone(), key.clone()));
        queue_live_replication(
            &self.state,
            auth.clone(),
            queued.0,
            queued.1,
            version_id,
            marker,
        )
        .await;
        Ok(DeletedObject {
            bucket,
            key,
            version_id: version_id.to_string(),
            delete_marker: marker,
            node_id: self.state.get_node_id().to_string(),
        })
    }

    /// Deletes the source of a move only while its head is still the copied version. Otherwise
    /// the delete is skipped, and the error names the copy.
    async fn delete_source(
        &self,
        auth: &AuthContext,
        place: (&BucketInfo, &str, &str),
        copied: &CopiedObject,
    ) -> Result<DeletedObject, CallToolResult> {
        let copy = format!(
            "the object was copied to {}/{} as version {}",
            copied.bucket, copied.key, copied.version_id
        );
        let source = copied.source_version_id.as_deref();
        let deleted = match source.map(Ulid::from_string) {
            Some(Ok(head)) => Some(self.delete_here(auth, place, Some(head)).await),
            _ => None,
        };
        match deleted {
            Some(Ok(deleted)) => Ok(deleted),
            Some(Err(DeleteObjectError::VersionChanged)) => Err(explained(
                ServerError::Conflict("source changed".to_string()),
                format!(
                    "{copy}, but the head of the source key changed meanwhile, so the move did \
                     not delete it"
                ),
            )),
            _ => Err(explained(
                ServerError::Conflict("source not deleted".to_string()),
                format!(
                    "{copy}, but deleting the source key failed and its state is not known; \
                     look at both keys before you delete one"
                ),
            )),
        }
    }

    /// Copies the source to the destination on this node and queues the new version's
    /// replication.
    async fn copy_here(
        &self,
        auth: &AuthContext,
        input: &CopyInput,
        (source, dest): (&BucketInfo, &BucketInfo),
    ) -> Result<CopiedObject, CallToolResult> {
        let source_version_id = (input.source_version_id.as_deref())
            .map(|version| {
                super::parse_ulid(
                    "source_version_id",
                    version,
                    "copy it from list_objects or stat_object, or omit it for the latest version",
                )
            })
            .transpose()?;
        let context = self.state.get_ctx();
        let realm = drive(GetConfigOperation::new(self.state.get_realm_id()), &context).await;
        let realm = realm.map_err(internal_error)?;
        let copy = CopyObjectInput {
            source_bucket: input.source_bucket.clone(),
            source_key: input.source_key.clone(),
            source_version_id,
            source_group_id: source.group_id,
            source_auth_context: auth.clone(),
            dest_bucket: input.dest_bucket.clone(),
            dest_key: input.dest_key.clone(),
            user_id: auth.user_id,
            group_id: dest.group_id,
            realm_id: self.state.get_realm_id(),
            node_id: self.state.get_node_id(),
            quota_ceiling: realm.quota.effective_group_ceiling(&dest.group_id),
            conditions: CopySourceConditions::default(),
            metadata: None,
            restrictions: auth.path_restrictions.clone(),
            references: CopyReferences::Preserve,
            job_id: None,
        };
        let operation = CopyObjectOperation::new(copy, node_routing(&context));
        let result = drive(operation, &context).await.map_err(copy_error)?;
        let place = (input.dest_bucket.clone(), input.dest_key.clone());
        queue_live_replication(
            &self.state,
            auth.clone(),
            place.0,
            place.1,
            result.version_id,
            false,
        )
        .await;
        Ok(CopiedObject {
            bucket: input.dest_bucket.clone(),
            key: input.dest_key.clone(),
            version_id: result.version_id.to_string(),
            size: result.size,
            source_version_id: result.source_version_id.map(|version| version.to_string()),
            node_id: self.state.get_node_id().to_string(),
        })
    }
}

fn guard_error(error: BucketGuardError) -> CallToolResult {
    match error {
        BucketGuardError::ReadOnly(_) | BucketGuardError::TableBucket(_) => {
            explained(ServerError::Forbidden, error)
        }
        error => internal_error(error),
    }
}

fn delete_error(error: DeleteObjectError) -> CallToolResult {
    match error {
        DeleteObjectError::NoSuchVersion => explained(ServerError::NotFound, error),
        DeleteObjectError::Distribution(error) => server_error(ServerError::from(error)),
        DeleteObjectError::PurgeFence(_)
        | DeleteObjectError::VersionChanged
        | DeleteObjectError::FenceTaken
        | DeleteObjectError::PreconditionFailed => {
            server_error(ServerError::Conflict(error.to_string()))
        }
        error => internal_error(error),
    }
}

fn copy_error(error: CopyObjectError) -> CallToolResult {
    match error {
        CopyObjectError::Get(error) => map_get_error(error),
        CopyObjectError::Put(error) => server_error(put_server_error(error)),
        CopyObjectError::EncryptionDowngrade => bad_request(error),
        CopyObjectError::PreconditionFailed => {
            server_error(ServerError::Conflict(error.to_string()))
        }
        error => internal_error(error),
    }
}

#[cfg(test)]
#[path = "objects_tests.rs"]
mod tests;
