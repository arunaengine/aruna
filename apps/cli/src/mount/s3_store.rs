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
        let (entries, skipped) = self.list_counted(relative_dir).await?;
        if skipped > 0 {
            eprintln!(
                "warning: left out {skipped} file(s) in /{relative_dir}, such as links, as they have no \
                 fixed checksum to read them by"
            );
        }
        Ok(entries)
    }

    async fn list_counted(&self, relative_dir: &str) -> Result<(Vec<CloudEntry>, usize), CliError> {
        let prefix = dir_prefix(&self.prefix, relative_dir)?;
        let mut entries: BTreeMap<String, CloudEntry> = BTreeMap::new();
        let mut skipped = 0usize;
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
                        Some(_) => {
                            skipped += 1;
                            continue;
                        }
                        None => match self.head_file(key).await? {
                            Some(meta) => meta,
                            None => {
                                skipped += 1;
                                continue;
                            }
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

        Ok((entries.into_values().collect(), skipped))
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

    /// Uploads a local snapshot file to `key` under a conditional guard (`If-None-Match: *` for
    /// new files or `If-Match: <etag>` for updates) so concurrent remote edits are never clobbered.
    pub async fn upload_file(
        &self,
        key: &str,
        local_path: &Path,
        condition: PutPrecondition,
    ) -> UploadOutcome {
        if self.read_only {
            return UploadOutcome::Failed(CliError::usage("mount is read-only"));
        }
        if let PutPrecondition::IfMatch(ref etag) = condition
            && !is_strong_etag(etag)
        {
            return UploadOutcome::Failed(CliError::usage(format!(
                "conditional upload of {key} requires a strong ETag"
            )));
        }
        let body = match ByteStream::from_path(local_path).await {
            Ok(body) => body,
            Err(error) => return UploadOutcome::Failed(CliError::Io(std::io::Error::other(error))),
        };
        let client = match self.client().await {
            Ok(client) => client,
            Err(error) => return UploadOutcome::Failed(error),
        };
        let mut request = client.put_object().bucket(&self.bucket).key(key).body(body);
        request = match condition {
            PutPrecondition::IfNoneMatch => request.if_none_match("*"),
            PutPrecondition::IfMatch(etag) => request.if_match(etag),
        };
        match request
            .customize()
            .config_override(
                aws_sdk_s3::config::Builder::new()
                    .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled()),
            )
            .send()
            .await
        {
            Ok(output) => match output
                .e_tag()
                .filter(|etag| is_strong_etag(etag))
                .map(str::to_string)
            {
                Some(etag) => UploadOutcome::Uploaded(etag),
                None => UploadOutcome::Failed(CliError::S3(format!(
                    "upload of {key} returned no strong ETag"
                ))),
            },
            Err(error) => {
                let status = error.raw_response().map(|raw| raw.status().as_u16());
                let mapped = s3_error(error);
                if status == Some(412) {
                    UploadOutcome::Conflict(mapped)
                } else {
                    UploadOutcome::Failed(mapped)
                }
            }
        }
    }

    /// Deletes one object in S3 unconditionally.
    pub async fn delete_object(&self, key: &str) -> Result<(), CliError> {
        if self.read_only {
            return Err(CliError::usage("mount is read-only"));
        }
        let client = self.client().await?;
        client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(s3_error)?;
        Ok(())
    }

    /// Deletes `key` only while its current live ETag still matches `expected_etag`.
    pub async fn delete_if_match(&self, key: &str, expected_etag: &str) -> Result<(), CliError> {
        if self.read_only {
            return Err(CliError::usage("mount is read-only"));
        }
        if !is_strong_etag(expected_etag) {
            return Err(CliError::usage(format!(
                "conditional delete of {key} requires a strong ETag"
            )));
        }
        let client = self.client().await?;
        client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .if_match(expected_etag)
            .send()
            .await
            .map_err(s3_error)?;
        Ok(())
    }

    /// Inspects whether `prefix` is empty and captures the exact strong ETag and head version ID
    /// of any folder marker present at `prefix` without mutating S3.
    pub async fn inspect_empty_dir(&self, prefix: &str) -> Result<DirState, CliError> {
        let client = self.client().await?;
        let page = client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .max_keys(2)
            .send()
            .await
            .map_err(s3_error)?;
        let mut has_marker = false;
        for object in page.contents() {
            let Some(key) = object.key() else {
                continue;
            };
            if key == prefix {
                has_marker = true;
            } else {
                return Ok(DirState::NonEmpty);
            }
        }
        if !has_marker {
            return Ok(DirState::EmptyNoMarker);
        }
        self.head_marker(prefix).await
    }

    async fn head_marker(&self, prefix: &str) -> Result<DirState, CliError> {
        let client = self.client().await?;
        match client
            .head_object()
            .bucket(&self.bucket)
            .key(prefix)
            .send()
            .await
        {
            Ok(head) => {
                let etag = head
                    .e_tag()
                    .filter(|etag| is_strong_etag(etag))
                    .map(str::to_string);
                let version_id = head
                    .version_id()
                    .filter(|id| !id.is_empty() && *id != "null")
                    .map(str::to_string);
                match (etag, version_id) {
                    (Some(etag), Some(version_id)) => {
                        Ok(DirState::EmptyWithMarker { etag, version_id })
                    }
                    _ => Ok(DirState::EmptyWeakMarker),
                }
            }
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|err| err.is_not_found())
                    || error.raw_response().map(|raw| raw.status().as_u16()) == Some(404) =>
            {
                Ok(DirState::EmptyNoMarker)
            }
            Err(error) => Err(s3_error(error)),
        }
    }

    /// Deletes an empty folder marker at `prefix` only while no children exist and the marker's
    /// live ETag and head version ID both still match; never issues an unconditional delete.
    pub async fn delete_dir_matched(
        &self,
        prefix: &str,
        expected_etag: &str,
        expected_version: &str,
    ) -> Result<DeleteMatch, CliError> {
        if self.read_only {
            return Err(CliError::usage("mount is read-only"));
        }
        if !is_strong_etag(expected_etag) || expected_version.is_empty() {
            return Err(CliError::usage(format!(
                "conditional folder delete of {prefix} requires a strong ETag and version ID"
            )));
        }
        let client = self.client().await?;
        let page = client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .max_keys(2)
            .send()
            .await
            .map_err(s3_error)?;
        for object in page.contents() {
            if object.key().is_some_and(|key| key != prefix) {
                return Ok(DeleteMatch::Mismatch);
            }
        }
        self.delete_guarded(prefix, expected_etag, Some(expected_version))
            .await
    }

    /// Deletes `key` only while its live ETag matches `expected_etag`, classifying 404 and 412.
    pub async fn delete_matched(
        &self,
        key: &str,
        expected_etag: &str,
    ) -> Result<DeleteMatch, CliError> {
        self.delete_guarded(key, expected_etag, None).await
    }

    async fn delete_guarded(
        &self,
        key: &str,
        expected_etag: &str,
        expected_version: Option<&str>,
    ) -> Result<DeleteMatch, CliError> {
        if self.read_only {
            return Err(CliError::usage("mount is read-only"));
        }
        if !is_strong_etag(expected_etag) {
            return Err(CliError::usage(format!(
                "conditional delete of {key} requires a strong ETag"
            )));
        }
        let client = self.client().await?;
        let req = client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .if_match(expected_etag);
        let outcome = if let Some(version) = expected_version {
            let version = version.to_string();
            req.customize()
                .mutate_request(move |http_req| {
                    http_req
                        .headers_mut()
                        .insert(HEAD_VERSION_HEADER, version.clone());
                })
                .send()
                .await
        } else {
            req.send().await
        };
        match outcome {
            Ok(_) => Ok(DeleteMatch::Deleted),
            Err(error) => match error.raw_response().map(|raw| raw.status().as_u16()) {
                Some(404) => Ok(DeleteMatch::Missing),
                Some(412) => Ok(DeleteMatch::Mismatch),
                _ => Err(s3_error(error)),
            },
        }
    }

    /// Copies `old_key` (matching `expected_etag`) to `new_key` only when `new_key` is absent.
    pub async fn copy_create(
        &self,
        old_key: &str,
        new_key: &str,
        expected_etag: &str,
    ) -> CopyOutcome {
        if self.read_only {
            return CopyOutcome::Refused(CliError::usage("mount is read-only"));
        }
        if !is_strong_etag(expected_etag) {
            return CopyOutcome::Refused(CliError::usage(format!(
                "rename of {old_key} requires a strong source ETag"
            )));
        }
        if old_key == new_key {
            return CopyOutcome::Created(expected_etag.to_string());
        }
        let client = match self.client().await {
            Ok(client) => client,
            Err(error) => return CopyOutcome::Uncertain(error),
        };
        match client
            .copy_object()
            .bucket(&self.bucket)
            .key(new_key)
            .copy_source(encode_copy_source(&self.bucket, old_key))
            .copy_source_if_match(expected_etag)
            .if_none_match("*")
            .customize()
            .config_override(
                aws_sdk_s3::config::Builder::new()
                    .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled()),
            )
            .send()
            .await
        {
            Ok(output) => match output
                .copy_object_result()
                .and_then(|result| result.e_tag())
                .filter(|etag| is_strong_etag(etag))
                .map(str::to_string)
            {
                Some(etag) => CopyOutcome::Created(etag),
                None => CopyOutcome::Uncertain(CliError::S3(format!(
                    "copy to {new_key} returned no strong ETag"
                ))),
            },
            Err(error) => {
                let status = error.raw_response().map(|raw| raw.status().as_u16());
                let mapped = s3_error(error);
                if status.is_some_and(|code| (400..500).contains(&code)) {
                    CopyOutcome::Refused(mapped)
                } else {
                    CopyOutcome::Uncertain(mapped)
                }
            }
        }
    }

    /// Renames one object via destination-fenced `CopyObject` followed by ETag-fenced
    /// `DeleteObject`, so neither a concurrent destination nor source write is clobbered.
    pub async fn rename_object(
        &self,
        old_key: &str,
        new_key: &str,
        expected_etag: &str,
    ) -> Result<String, CliError> {
        let new_etag = match self.copy_create(old_key, new_key, expected_etag).await {
            CopyOutcome::Created(etag) => etag,
            CopyOutcome::Refused(error) | CopyOutcome::Uncertain(error) => return Err(error),
        };
        if old_key != new_key {
            self.delete_if_match(old_key, expected_etag).await?;
        }
        Ok(new_etag)
    }

    /// Revokes any owned S3 session on unmount.
    pub async fn close(self) {
        self.source.into_inner().close().await;
    }
}

/// Auto-refreshing or static S3 client owned by one Cloud Files sync root.
pub struct S3Source(SourceInner);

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

/// Extracts the immediate single-component child name below `prefix`.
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

enum SourceInner {
    /// Short-lived node S3 session refreshed before expiry and revoked on close.
    Session(Box<S3Access>),
    /// Static S3 client built from caller-supplied credentials.
    Static(aws_sdk_s3::Client),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_child_names() {
        assert_eq!(child_name("raw/a.txt", "raw/").as_deref(), Some("a.txt"));
        assert_eq!(child_name("raw/sub/", "raw/").as_deref(), Some("sub"));
        assert_eq!(child_name("raw/", "raw/"), None);
        assert_eq!(child_name("raw/sub/deep.txt", "raw/"), None);
    }

    #[test]
    fn encodes_copy_sources() {
        assert_eq!(
            encode_copy_source("lab-data", "raw/run 1/file+2.csv"),
            "lab%2Ddata/raw/run%201/file%2B2%2Ecsv"
        );
    }

    #[test]
    fn maps_unicode_keys() {
        // Copy sources encode every non-alphanumeric byte of each part but keep the separators.
        assert_eq!(
            encode_copy_source("b", "dir/\u{e4} \u{fc}/x"),
            "b/dir/%C3%A4%20%C3%BC/x"
        );
        assert_eq!(child_name("a.txt", "").as_deref(), Some("a.txt"));
        assert_eq!(child_name("rawx/a.txt", "raw/"), None);
        assert_eq!(child_name("raw//", "raw/"), None);
    }

    #[tokio::test]
    async fn skips_weak_etags() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = concat!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            "<Name>lab</Name><Prefix></Prefix><KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys>",
            "<IsTruncated>false</IsTruncated>",
            "<Contents><Key>weak.bin</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>",
            "<ETag>W/&quot;weak-1&quot;</ETag><Size>10</Size></Contents>",
            "<Contents><Key>strong.bin</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>",
            "<ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag><Size>5</Size></Contents>",
            "</ListBucketResult>",
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let mut seen = Vec::new();
            while !seen.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buf).await.unwrap();
                if read == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..read]);
            }
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "ak", "sk", None, None, "test",
            ))
            .build();
        let client = aws_sdk_s3::Client::from_conf(config);
        let backend = CloudBackend::new(
            S3Source::from_client(client),
            "lab".to_string(),
            String::new(),
            true,
        );

        let (entries, skipped) = backend.list_counted("").await.unwrap();
        server.await.unwrap();

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "strong.bin");
        assert_eq!(skipped, 1);
    }
}
