//! S3-backed directory listing, range hydration, upload, delete and rename for Cloud Files.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;

use aws_sdk_s3::primitives::ByteStream;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::sync::Mutex;

use crate::error::{CliError, s3_error};
use crate::mount::placeholder::{ByteChunk, CloudEntry, dir_prefix, is_strong_etag};
use crate::mount::tunnel::validate_mount_url;
use crate::transfer::S3Access;

/// Header guarding an unversioned S3 delete marker on an exact current head version ID.
const HEAD_VERSION_HEADER: &str = "x-aruna-if-match-version-id";

/// Result of probing one S3 object key via `HeadObject`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectHead {
    /// Confirmed 404 / NoSuchKey absence.
    Missing,
    /// Object exists with a verified strong ETag.
    Strong(String),
    /// Object exists with a weak or absent ETag (for example, an external reference).
    Other,
}

/// Strong ETag and byte length returned by `HeadObject` for upload reconciliation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectMeta {
    /// Confirmed 404 / NoSuchKey absence.
    Missing,
    /// Object exists with a verified strong ETag and exact content length.
    Strong { etag: String, size: u64 },
    /// Object exists with a weak or absent ETag.
    Other,
}

/// Outcome of an ETag-fenced conditional S3 delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteMatch {
    Deleted,
    Missing,
    Mismatch,
}

/// Remote state of a folder prefix inspected before authorizing a local Cloud Files folder delete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirState {
    /// Prefix still holds at least one child object key.
    NonEmpty,
    /// Prefix has no child keys and no explicit `/` folder marker object.
    EmptyNoMarker,
    /// Prefix has no child keys and an explicit `/` marker with verified strong ETag and version.
    EmptyWithMarker { etag: String, version_id: String },
    /// Prefix has an explicit `/` marker whose ETag or version ID is missing or weak.
    EmptyWeakMarker,
}

/// S3 conditional write guard enforced on Cloud Files local uploads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutPrecondition {
    /// Only create a new object (`If-None-Match: *`).
    IfNoneMatch,
    /// Only update while the current remote ETag still matches (`If-Match: <etag>`).
    IfMatch(String),
}

/// Outcome of a conditional Cloud Files S3 upload.
#[derive(Debug)]
pub enum UploadOutcome {
    /// Committed with this verified strong ETag.
    Uploaded(String),
    /// Server rejected the precondition (HTTP 412); remote object changed concurrently.
    Conflict(CliError),
    /// Transient or other upload failure.
    Failed(CliError),
}

/// Outcome of a destination-fenced (`If-None-Match: *`) conditional S3 copy.
#[derive(Debug)]
pub enum CopyOutcome {
    /// Destination was created with this verified strong ETag.
    Created(String),
    /// Server definitely refused the copy (HTTP 4xx) without creating the destination.
    Refused(CliError),
    /// Network, timeout, or 5xx error where destination creation is uncertain.
    Uncertain(CliError),
}

/// Auto-refreshing or static S3 client owned by one Cloud Files sync root.
pub struct S3Source(SourceInner);

enum SourceInner {
    /// Short-lived node S3 session refreshed before expiry and revoked on close.
    Session(Box<S3Access>),
    /// Static S3 client built from caller-supplied credentials.
    Static(aws_sdk_s3::Client),
}

impl S3Source {
    /// Wraps a static caller-supplied S3 client.
    pub fn from_client(client: aws_sdk_s3::Client) -> Self {
        Self(SourceInner::Static(client))
    }

    /// Wraps an auto-refreshing Aruna CLI S3 session.
    pub(crate) fn from_session(access: S3Access) -> Self {
        Self(SourceInner::Session(Box::new(access)))
    }

    /// Returns a live S3 client, refreshing an expiring session if needed and validating its URL.
    pub async fn client(&mut self) -> Result<aws_sdk_s3::Client, CliError> {
        match &mut self.0 {
            SourceInner::Session(access) => {
                let client = access.client().await?;
                validate_mount_url(access.endpoint())?;
                Ok(client)
            }
            SourceInner::Static(client) => Ok(client.clone()),
        }
    }

    /// Revokes an owned S3 session when shutting down the mount.
    pub async fn close(self) {
        if let SourceInner::Session(access) = self.0 {
            access.revoke().await;
        }
    }
}

/// Async S3 operations used by Windows Cloud Files callbacks.
pub struct CloudBackend {
    source: Mutex<S3Source>,
    bucket: String,
    prefix: String,
    read_only: bool,
}

impl CloudBackend {
    pub fn new(source: S3Source, bucket: String, prefix: String, read_only: bool) -> Self {
        Self {
            source: Mutex::new(source),
            bucket,
            prefix,
            read_only,
        }
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    async fn client(&self) -> Result<aws_sdk_s3::Client, CliError> {
        self.source.lock().await.client().await
    }

    /// Lists direct child folders and files under `relative_dir`.
    pub async fn list_dir(&self, relative_dir: &str) -> Result<Vec<CloudEntry>, CliError> {
        let prefix = dir_prefix(&self.prefix, relative_dir)?;
        let mut entries: BTreeMap<String, CloudEntry> = BTreeMap::new();
        let mut continuation: Option<String> = None;

        loop {
            let client = self.client().await?;
            let page = client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&prefix)
                .delimiter("/")
                .set_continuation_token(continuation.clone())
                .send()
                .await
                .map_err(s3_error)?;

            for common in page.common_prefixes() {
                let Some(full_prefix) = common.prefix() else {
                    continue;
                };
                let Some(name) = child_name(full_prefix, &prefix) else {
                    continue;
                };
                entries.entry(name.clone()).or_insert_with(|| CloudEntry {
                    name,
                    key: full_prefix.to_string(),
                    is_dir: true,
                    size: 0,
                    modified_secs: 0,
                    etag: None,
                });
            }

            for object in page.contents() {
                let Some(key) = object.key() else {
                    continue;
                };
                if key == prefix {
                    continue;
                }
                let Some(name) = child_name(key, &prefix) else {
                    continue;
                };
                let is_dir = key.ends_with('/');
                let size = if is_dir {
                    0
                } else {
                    object.size().unwrap_or(0).max(0) as u64
                };
                let modified_secs = object.last_modified().map_or(0, |dt| dt.secs());
                let etag = object
                    .e_tag()
                    .filter(|value| !value.is_empty())
                    .map(str::to_string);
                if is_dir {
                    entries.entry(name.clone()).or_insert_with(|| CloudEntry {
                        name,
                        key: key.to_string(),
                        is_dir: true,
                        size: 0,
                        modified_secs,
                        etag: None,
                    });
                } else {
                    let (size, modified_secs, etag) = match etag {
                        Some(etag) if is_strong_etag(&etag) => (size, modified_secs, etag),
                        Some(_) => continue,
                        None => match self.head_file(key).await? {
                            Some(meta) => meta,
                            None => continue,
                        },
                    };
                    entries.insert(
                        name.clone(),
                        CloudEntry {
                            name,
                            key: key.to_string(),
                            is_dir: false,
                            size,
                            modified_secs,
                            etag: Some(etag),
                        },
                    );
                }
            }

            if page.is_truncated() == Some(true) {
                continuation = page.next_continuation_token().map(str::to_string);
                if continuation.is_none() {
                    break;
                }
            } else {
                break;
            }
        }

        Ok(entries.into_values().collect())
    }

    async fn head_file(&self, key: &str) -> Result<Option<(u64, i64, String)>, CliError> {
        let client = self.client().await?;
        let head = client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(s3_error)?;
        let etag = head
            .e_tag()
            .filter(|etag| !etag.is_empty())
            .ok_or_else(|| CliError::S3(format!("object {key} returned no ETag")))?;
        if !is_strong_etag(etag) {
            return Ok(None);
        }
        let size = head
            .content_length()
            .ok_or_else(|| CliError::S3(format!("object {key} returned no Content-Length")))?
            .max(0) as u64;
        let modified_secs = head.last_modified().map_or(0, |dt| dt.secs());
        Ok(Some((size, modified_secs, etag.to_string())))
    }

    /// Probes `key` via `HeadObject`, distinguishing confirmed 404 absence from weak/missing ETags.
    pub async fn head_object(&self, key: &str) -> Result<ObjectHead, CliError> {
        match self.head_meta(key).await? {
            ObjectMeta::Missing => Ok(ObjectHead::Missing),
            ObjectMeta::Strong { etag, .. } => Ok(ObjectHead::Strong(etag)),
            ObjectMeta::Other => Ok(ObjectHead::Other),
        }
    }

    /// Probes `key` via `HeadObject`, returning both strong ETag and byte size for reconciliation.
    pub async fn head_meta(&self, key: &str) -> Result<ObjectMeta, CliError> {
        let client = self.client().await?;
        match client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(head) => match (
                head.e_tag().filter(|etag| is_strong_etag(etag)),
                head.content_length()
                    .and_then(|len| u64::try_from(len).ok()),
            ) {
                (Some(etag), Some(size)) => Ok(ObjectMeta::Strong {
                    etag: etag.to_string(),
                    size,
                }),
                _ => Ok(ObjectMeta::Other),
            },
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|err| err.is_not_found())
                    || error.raw_response().map(|raw| raw.status().as_u16()) == Some(404) =>
            {
                Ok(ObjectMeta::Missing)
            }
            Err(error) => Err(s3_error(error)),
        }
    }

    /// Reads one byte chunk of `key` from S3 for progressive placeholder hydration, requiring a
    /// strong `expected_etag` via `If-Match` so chunks never assemble mixed object versions.
    pub async fn fetch_range(
        &self,
        key: &str,
        expected_etag: &str,
        chunk: ByteChunk,
    ) -> Result<Vec<u8>, CliError> {
        if !is_strong_etag(expected_etag) {
            return Err(CliError::usage(format!(
                "range read of {key} requires a strong ETag"
            )));
        }
        let client = self.client().await?;
        let response = client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .if_match(expected_etag)
            .range(chunk.http_range())
            .send()
            .await
            .map_err(s3_error)?;
        let actual_etag = response
            .e_tag()
            .filter(|etag| is_strong_etag(etag))
            .ok_or_else(|| CliError::S3(format!("range read of {key} returned no strong ETag")))?;
        if actual_etag.trim_matches('"') != expected_etag.trim_matches('"') {
            return Err(CliError::S3(format!(
                "object {key} changed during hydration (expected {expected_etag}, got {actual_etag})"
            )));
        }
        let collected = response
            .body
            .collect()
            .await
            .map_err(|error| CliError::S3(format!("range read of {key} failed: {error}")))?;
        Ok(collected.into_bytes().to_vec())
    }

}

pub fn child_name(full_key: &str, prefix: &str) -> Option<String> {
    let rest = full_key.strip_prefix(prefix)?;
    let trimmed = rest.trim_end_matches('/');
    if trimmed.is_empty() || trimmed.contains('/') {
        return None;
    }
    Some(trimmed.to_string())
}

/// Encodes `bucket/key` for S3 `x-amz-copy-source`, preserving `/` separators.
pub fn encode_copy_source(bucket: &str, key: &str) -> String {
    let bucket = utf8_percent_encode(bucket, NON_ALPHANUMERIC);
    let encoded_key = key
        .split('/')
        .map(|segment| utf8_percent_encode(segment, NON_ALPHANUMERIC).to_string())
        .collect::<Vec<_>>()
        .join("/");
    format!("{bucket}/{encoded_key}")
}

