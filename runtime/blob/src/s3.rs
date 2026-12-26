//! Creates an aws S3 client from backend config and makes a bucket with the right region.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::egress::EgressGuard;
use crate::opendal::{environment_variable, s3_region};
use aruna_core::errors::BlobError;
use aruna_core::stream::{BackendStream, BoxStream, StreamError};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketLocationConstraint, CompletedMultipartUpload, CompletedPart, CreateBucketConfiguration,
};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use http_body::{Frame, SizeHint};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::timeout;

const DEFAULT_REGION: &str = "eu-central-1";
/// A copy source names a key as a URL path: everything but unreserved characters and `/`.
const COPY_SOURCE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'/');
// AWS rejects CreateBucket requests that name us-east-1 explicitly.
const IMPLICIT_REGION: &str = "us-east-1";
/// User metadata naming the version whose write an empty reservation holds a path for.
pub(crate) const RESERVATION: &str = "aruna-reservation";

/// The provider's own multipart calls for one bucket. OpenDAL picks part boundaries itself and
/// hides the upload id, so in-place multipart uploads and their cleanup use this client.
#[derive(Clone, Debug)]
pub struct NativeMultipart {
    client: Client,
    bucket: String,
    root: String,
    /// Bounds the small reservation requests a write waits on.
    control_timeout: Duration,
}

impl NativeMultipart {
    /// Builds the client from an S3 backend's service config.
    pub fn from_config(
        config: &HashMap<String, String>,
        bucket: &str,
        root: &str,
        transport: Transport<'_>,
        control_timeout: Duration,
    ) -> Result<Self, BlobError> {
        Ok(Self {
            client: config_client(config, transport)?,
            bucket: bucket.to_string(),
            root: root.to_string(),
            control_timeout,
        })
    }

    /// A client over a given http client, so a test can answer its requests without a network.
    #[cfg(test)]
    pub(crate) fn with_http(
        config: &HashMap<String, String>,
        http: SharedHttpClient,
        control_timeout: Duration,
    ) -> Result<Self, BlobError> {
        Ok(Self {
            client: build_client(config, http)?,
            bucket: "bucket".to_string(),
            root: String::new(),
            control_timeout,
        })
    }

    #[cfg(test)]
    pub(crate) fn region(&self) -> Option<String> {
        self.client.config().region().map(ToString::to_string)
    }

    /// Number and size of each part of a completed object.
    #[cfg(test)]
    pub(crate) async fn part_sizes(&self, path: &str) -> Vec<(i32, u64)> {
        use aws_sdk_s3::types::ObjectAttributes;
        let request = self.client.get_object_attributes().bucket(&self.bucket);
        let request = request.key(self.key(path)).max_parts(1000);
        let output = request
            .object_attributes(ObjectAttributes::ObjectParts)
            .send()
            .await
            .unwrap();
        let parts = output.object_parts().unwrap().parts();
        let size = |part: &aws_sdk_s3::types::ObjectPart| part.size().unwrap() as u64;
        parts
            .iter()
            .map(|part| (part.part_number().unwrap(), size(part)))
            .collect()
    }

    /// The object key OpenDAL uses for `path` under this backend's root.
    fn key(&self, path: &str) -> String {
        let path = path.trim_start_matches('/');
        match self.root.trim_matches('/') {
            "" => path.to_string(),
            root => format!("{root}/{path}"),
        }
    }

    pub async fn create(&self, path: &str) -> Result<String, BlobError> {
        let output = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(self.key(path))
            .send()
            .boxed()
            .await
            .map_err(|error| write_error("create", error))?;
        output
            .upload_id()
            .map(str::to_string)
            .ok_or_else(|| BlobError::WriteError("backend returned no multipart upload id".into()))
    }

    /// Streams one part straight to the backend and returns its ETag.
    pub async fn upload_part(
        &self,
        path: &str,
        upload_id: &str,
        part_number: u16,
        size: u64,
        body: BackendStream<Result<Bytes, StreamError>>,
    ) -> Result<String, BlobError> {
        let length = i64::try_from(size)
            .map_err(|_| BlobError::WriteError("part is too large".to_string()))?;
        let body = PartBody {
            stream: body.0,
            size,
        };
        let output = self
            .client
            .upload_part()
            .bucket(&self.bucket)
            .key(self.key(path))
            .upload_id(upload_id)
            .part_number(i32::from(part_number))
            .content_length(length)
            .body(ByteStream::from_body_1_x(body))
            .send()
            .boxed()
            .await
            .map_err(|error| write_error("upload part", error))?;
        output
            .e_tag()
            .map(str::to_string)
            .ok_or_else(|| BlobError::WriteError("backend returned no part ETag".to_string()))
    }

    /// Copies a whole object of the same provider into one part, so no byte passes the node.
    pub async fn copy_part(
        &self,
        path: &str,
        upload_id: &str,
        part_number: u16,
        source: &NativeMultipart,
        source_path: &str,
    ) -> Result<String, BlobError> {
        let part = (part_number, None);
        self.copy_range(path, upload_id, part, (source, source_path, None, None))
            .await
    }

    /// Copies `range` (inclusive), or all, of one provider `version` of a source object into
    /// one part; without a version only while the source has the ETag `if_match`.
    pub async fn copy_range(
        &self,
        path: &str,
        upload_id: &str,
        (part_number, range): (u16, Option<(u64, u64)>),
        (source, source_path, version, if_match): (
            &NativeMultipart,
            &str,
            Option<&str>,
            Option<&str>,
        ),
    ) -> Result<String, BlobError> {
        let range = range.map(|(first, last)| format!("bytes={first}-{last}"));
        let output = self
            .client
            .upload_part_copy()
            .bucket(&self.bucket)
            .key(self.key(path))
            .upload_id(upload_id)
            .part_number(i32::from(part_number))
            .copy_source(source.copy_source(source_path, version))
            .set_copy_source_range(range)
            .set_copy_source_if_match(
                if_match.map(|etag| format!("\"{}\"", etag.trim_matches('"'))),
            )
            .send()
            .boxed()
            .await
            .map_err(|error| copy_error("copy part", error))?;
        output
            .copy_part_result()
            .and_then(|result| result.e_tag())
            .map(str::to_string)
            .ok_or_else(|| BlobError::WriteError("backend returned no copied part ETag".into()))
    }

    /// Copies one provider `version` of a source object, or its current bytes while it has the
    /// ETag `if_match`, onto `path` in one request; answers the copy's version id and ETag.
    pub async fn copy_object(
        &self,
        path: &str,
        (source, source_path, version, if_match): (
            &NativeMultipart,
            &str,
            Option<&str>,
            Option<&str>,
        ),
    ) -> Result<(Option<String>, Option<String>), BlobError> {
        let output = self
            .client
            .copy_object()
            .bucket(&self.bucket)
            .key(self.key(path))
            .copy_source(source.copy_source(source_path, version))
            .set_copy_source_if_match(
                if_match.map(|etag| format!("\"{}\"", etag.trim_matches('"'))),
            )
            .send()
            .boxed()
            .await
            .map_err(|error| copy_error("copy object", error))?;
        let etag = output
            .copy_object_result()
            .and_then(|result| result.e_tag());
        let version = output.version_id().map(str::to_string);
        Ok((version, etag.map(str::to_string)))
    }

    /// The copy source naming `path` of this bucket, at `version` when one is given.
    fn copy_source(&self, path: &str, version: Option<&str>) -> String {
        let key = self.key(path);
        let encoded = utf8_percent_encode(&key, COPY_SOURCE);
        match version {
            Some(version) => {
                let version = utf8_percent_encode(version, COPY_SOURCE);
                format!("{}/{encoded}?versionId={version}", self.bucket)
            }
            None => format!("{}/{encoded}", self.bucket),
        }
    }

    /// Creates an empty folder marker at `path` only while no object exists at that key.
    pub async fn create_folder_exclusive(
        &self,
        path: &str,
    ) -> Result<(Option<String>, Option<String>), BlobError> {
        let put = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(path))
            .if_none_match("*")
            .body(ByteStream::from_static(b""))
            .send()
            .boxed()
            .await;
        match put {
            Ok(output) => Ok((
                output.version_id().map(str::to_string),
                output.e_tag().map(str::to_string),
            )),
            Err(error) => match status(&error) {
                Some(412 | 409) => Err(BlobError::PathTaken),
                Some(501) => Err(BlobError::ConditionalUnsupported),
                _ if error.code() == Some("NotImplemented") => {
                    Err(BlobError::ConditionalUnsupported)
                }
                _ => Err(BlobError::WriteError(reason(
                    "create folder marker",
                    &error,
                ))),
            },
        }
    }

    /// Creates an empty object at `path` for the write of `version` only while the path is
    /// free, the one create-only request every S3 storage honors; completions and copies may
    /// ignore their conditions. This version's own reservation there counts as reserved.
    pub async fn reserve(&self, path: &str, version: &str) -> Result<(), BlobError> {
        let put = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(path))
            .if_none_match("*")
            .metadata(RESERVATION, version)
            .body(ByteStream::from_static(b""))
            .send()
            .boxed();
        let Ok(put) = timeout(self.control_timeout, put).await else {
            // The provider may have stored the reservation after the wait ended. Left there, it
            // would hold the path with no write behind it, so a found one stays this write's own.
            return match self.reservation(path).await {
                Ok(Some(found)) if found.version == version => Ok(()),
                _ => Err(BlobError::WriteError("timed out reserving the path".into())),
            };
        };
        let Err(error) = put else {
            return Ok(());
        };
        match status(&error) {
            // 409 answers a conditional write of the same key still under way.
            Some(412 | 409) => match self.reservation(path).await? {
                Some(found) if found.version == version => Ok(()),
                _ => Err(BlobError::PathTaken),
            },
            Some(501) => Err(BlobError::ConditionalUnsupported),
            _ if error.code() == Some("NotImplemented") => Err(BlobError::ConditionalUnsupported),
            _ => Err(BlobError::WriteError(reason("reserve the path", &error))),
        }
    }

    /// Whether `path` still holds the empty reservation of `version`, checked right before the
    /// request that replaces it.
    pub async fn holds(&self, path: &str, version: &str) -> Result<bool, BlobError> {
        let found = self.reservation(path).await?;
        Ok(found.is_some_and(|found| found.version == version))
    }

    /// The empty reservation `path` holds now, if it holds one.
    async fn reservation(&self, path: &str) -> Result<Option<Reservation>, BlobError> {
        let head = self.client.head_object().bucket(&self.bucket);
        let head = head.key(self.key(path)).send().boxed();
        let Ok(head) = timeout(self.control_timeout, head).await else {
            return Err(BlobError::ReadError(
                "timed out reading the reservation".into(),
            ));
        };
        let output = match head {
            Ok(output) => output,
            Err(error) if status(&error) == Some(404) => return Ok(None),
            Err(error) => {
                return Err(BlobError::ReadError(reason("head object", &error)));
            }
        };
        let version = output.metadata().and_then(|found| found.get(RESERVATION));
        let (Some(version), Some(0)) = (version, output.content_length()) else {
            return Ok(None);
        };
        Ok(Some(Reservation {
            version: version.clone(),
            object_version: output
                .version_id()
                .filter(|id| *id != "null")
                .map(Into::into),
        }))
    }

    /// Removes the empty reservation of `version` at `path` and never anything else: only its
    /// exact object version, where the storage keeps versions. Elsewhere the reservation stays,
    /// as a foreign empty file has the same ETag.
    pub async fn unreserve(&self, path: &str, version: &str) -> Result<(), BlobError> {
        self.unreserve_if(path, |found| found == version).await
    }

    /// The same for the reservation of `version` or an earlier one, once the file above it is
    /// gone. Version ids sort by their time, and a later write already ended an earlier one.
    pub async fn unreserve_older(&self, path: &str, version: &str) -> Result<(), BlobError> {
        self.unreserve_if(path, |found| {
            found.len() == version.len() && found <= version
        })
        .await
    }

    async fn unreserve_if(&self, path: &str, own: impl Fn(&str) -> bool) -> Result<(), BlobError> {
        let found = self.reservation(path).await?;
        let found = found.filter(|found| own(&found.version));
        let Some(id) = found.and_then(|found| found.object_version) else {
            return Ok(());
        };
        let delete = self.client.delete_object().bucket(&self.bucket);
        let request = delete.key(self.key(path)).version_id(id).send().boxed();
        let Ok(deleted) = timeout(self.control_timeout, request).await else {
            return Err(BlobError::DeleteError(
                "timed out deleting the reservation".into(),
            ));
        };
        let error = match deleted {
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        match status(&error) {
            Some(404) => Ok(()),
            _ => Err(BlobError::DeleteError(reason("delete reservation", &error))),
        }
    }

    /// Assembles the listed parts, in order, under the backend ETags recorded for them, and
    /// answers the object's version id and ETag. `if_not_exists` fails with `PathTaken` on a
    /// taken key.
    pub async fn complete(
        &self,
        path: &str,
        upload_id: &str,
        parts: &[(u16, String)],
        if_not_exists: bool,
    ) -> Result<(Option<String>, Option<String>), BlobError> {
        let parts = parts
            .iter()
            .map(|(part_number, etag)| {
                CompletedPart::builder()
                    .part_number(i32::from(*part_number))
                    .e_tag(etag)
                    .build()
            })
            .collect();
        let request = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(self.key(path))
            .upload_id(upload_id)
            .set_if_none_match(if_not_exists.then(|| "*".to_string()))
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            );
        let output = request
            .send()
            .boxed()
            .await
            .map_err(|error| match status(&error) {
                Some(412) => BlobError::PathTaken,
                _ => write_error("complete", error),
            })?;
        let tag = output.e_tag().map(str::to_string);
        Ok((output.version_id().map(str::to_string), tag))
    }

    /// Whether the storage still keeps the upload open, so it never completed. An unclear answer
    /// counts as open.
    pub async fn is_open(&self, path: &str, upload_id: &str) -> bool {
        let request = self.client.list_parts().bucket(&self.bucket);
        let request = request.key(self.key(path)).upload_id(upload_id);
        let listed = request.max_parts(1).send().boxed();
        match timeout(self.control_timeout, listed).await {
            Ok(Err(error)) => error.code() != Some("NoSuchUpload"),
            Ok(Ok(_)) | Err(_) => true,
        }
    }

    /// Frees the stored parts of one upload; an upload the backend no longer has is gone already.
    pub async fn abort(&self, path: &str, upload_id: &str) -> Result<(), BlobError> {
        match self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(self.key(path))
            .upload_id(upload_id)
            .send()
            .boxed()
            .await
        {
            Ok(_) => Ok(()),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|service| service.is_no_such_upload()) =>
            {
                Ok(())
            }
            Err(error) => Err(BlobError::DeleteError(reason(
                "abort multipart upload",
                &error,
            ))),
        }
    }

    /// Aborts every unfinished upload of exactly this path, such as one an abandoned writer left.
    pub async fn abort_path(&self, path: &str) -> Result<usize, BlobError> {
        let key = self.key(path);
        let mut aborted = 0;
        let mut key_marker = None;
        let mut upload_marker = None;
        loop {
            let page = self
                .client
                .list_multipart_uploads()
                .bucket(&self.bucket)
                .prefix(&key)
                .set_key_marker(key_marker.take())
                .set_upload_id_marker(upload_marker.take())
                .send()
                .boxed()
                .await
                .map_err(|error| {
                    BlobError::DeleteError(reason("list multipart uploads", &error))
                })?;
            for upload in page.uploads() {
                if upload.key() != Some(key.as_str()) {
                    continue;
                }
                if let Some(upload_id) = upload.upload_id() {
                    self.abort(path, upload_id).await?;
                    aborted += 1;
                }
            }
            if !page.is_truncated().unwrap_or(false) {
                return Ok(aborted);
            }
            key_marker = page.next_key_marker().map(str::to_string);
            upload_marker = page.next_upload_id_marker().map(str::to_string);
            if key_marker.is_none() && upload_marker.is_none() {
                return Ok(aborted);
            }
        }
    }
}

/// The pooled connections an SDK client sends through, owned by one egress guard.
#[derive(Clone, Copy, Debug)]
pub enum Transport<'a> {
    /// A tenant storage: every connection is screened against the egress policy.
    Screened(&'a EgressGuard),
    /// A node backend the operator configured, reached without the screen.
    Direct(&'a EgressGuard),
}

pub async fn create_s3_client(
    endpoint: &str,
    region: Option<String>,
    access_key_id: &str,
    secret_key: &str,
    force_path_style: bool,
    http: SharedHttpClient,
) -> Result<Client, BlobError> {
    let creds = Credentials::new(access_key_id, secret_key, None, None, "Aruna_v3");
    // An unpinned region makes the SDK resolve one through the EC2 metadata service.
    let region = Region::new(region.unwrap_or_else(|| DEFAULT_REGION.to_string()));
    let client_config = aws_config::defaults(BehaviorVersion::latest())
        .http_client(http)
        .region(region.clone())
        .credentials_provider(creds)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(aws_sdk_s3::config::ResponseChecksumValidation::WhenRequired)
        .load()
        .await;
    let s3_config = aws_sdk_s3::config::Builder::from(&client_config)
        .region(region)
        .endpoint_url(endpoint)
        .force_path_style(force_path_style)
        .build();

    Ok(Client::from_conf(s3_config))
}

pub async fn make_bucket(
    bucket: &str,
    config: &HashMap<String, String>,
    guard: &EgressGuard,
) -> Result<(), BlobError> {
    let region = config
        .get("region")
        .cloned()
        .unwrap_or_else(|| DEFAULT_REGION.to_string());
    let s3_client = create_s3_client(
        required_key(config, "endpoint")?,
        Some(region.clone()),
        required_key(config, "access_key_id")?,
        required_key(config, "secret_access_key")?,
        config
            .get("force_path_style")
            .map(|val| val.parse::<bool>().unwrap_or(true))
            .unwrap_or(true),
        guard.direct_sdk_client(),
    )
    .await?;

    if s3_client
        .get_bucket_location()
        .bucket(bucket)
        .send()
        .await
        .is_ok()
    {
        return Ok(());
    }

    let mut request = s3_client.create_bucket().bucket(bucket);
    if let Some(constraint) = location_constraint(&region) {
        request = request.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(constraint)
                .build(),
        );
    }

    match request.send().await {
        Ok(_) => Ok(()),
        Err(err) => match err.as_service_error() {
            // A racing creator won: the bucket is ours, or at least reachable.
            Some(service) if service.is_bucket_already_owned_by_you() => Ok(()),
            Some(service) if service.is_bucket_already_exists() => s3_client
                .get_bucket_location()
                .bucket(bucket)
                .send()
                .await
                .map(|_| ())
                .map_err(|_| bucket_refusal(&err, config)),
            _ => Err(bucket_refusal(&err, config)),
        },
    }
}

/// The ETag a provider gives an object assembled from these parts: the MD5 of their binary MD5s
/// and the part count. `None` when a part ETag is not a plain MD5, as with SSE-KMS.
pub fn multipart_etag(etags: &[(u16, String)]) -> Option<String> {
    let mut digests = Vec::with_capacity(etags.len() * 16);
    for (_, etag) in etags {
        let digest = hex::decode(etag.trim_matches('"')).ok()?;
        if digest.len() != 16 {
            return None;
        }
        digests.extend(digest);
    }
    let digest = md5::compute(&digests);
    Some(format!("{}-{}", hex::encode(digest.0), etags.len()))
}

/// Finds `bucket` on a tenant S3 storage or creates it in the storage's region; `true` when
/// Aruna created it. A storage that never answers fails after `limit`, since a schedule waits.
/// A name the storage refuses, as one of another account, answers `MakeBucketError`.
pub async fn ensure_bucket(
    config: &HashMap<String, String>,
    bucket: &str,
    guard: &EgressGuard,
    limit: Duration,
) -> Result<bool, BlobError> {
    let client = config_client(config, Transport::Screened(guard))?;
    let ensured = timeout(limit, find_or_create(&client, config, bucket)).await;
    ensured.map_err(|_| unanswered())?
}

async fn find_or_create(
    client: &Client,
    config: &HashMap<String, String>,
    bucket: &str,
) -> Result<bool, BlobError> {
    if head_bucket(client, bucket).await? {
        return Ok(false);
    }
    let region = s3_region(config, environment_variable).unwrap_or_default();
    let mut request = client.create_bucket().bucket(bucket);
    if let Some(constraint) = location_constraint(&region) {
        request = request.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(constraint)
                .build(),
        );
    }
    match request.send().boxed().await {
        Ok(_) => Ok(true),
        Err(error) => match error.as_service_error() {
            Some(service) if service.is_bucket_already_owned_by_you() => Ok(false),
            Some(service) if service.is_bucket_already_exists() => Err(BlobError::MakeBucketError(
                format!("The bucket name `{bucket}` is taken by another account."),
            )),
            _ => Err(bucket_error(bucket, "create", &error)),
        },
    }
}

/// What a found bucket holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BucketContent {
    Nothing,
    /// Only the test object of this storage, which an earlier check could not delete.
    TestObject,
    Files,
}

/// What `bucket` holds, also outside the root of the storage; `own` is the whole key of the
/// storage's test object. It fails after `limit` and refuses like [`ensure_bucket`].
pub async fn bucket_content(
    config: &HashMap<String, String>,
    (bucket, own): (&str, &str),
    guard: &EgressGuard,
    limit: Duration,
) -> Result<BucketContent, BlobError> {
    let client = config_client(config, Transport::Screened(guard))?;
    let list = client.list_objects_v2().bucket(bucket).max_keys(2);
    let listed = timeout(limit, list.send().boxed()).await;
    let listed = listed.map_err(|_| unanswered())?;
    let page = listed.map_err(|error| bucket_error(bucket, "list", &error))?;
    // A page cut short may hide files behind the keys it shows.
    if page.is_truncated() == Some(true) {
        return Ok(BucketContent::Files);
    }
    let mut keys = page.contents().iter().map(|object| object.key());
    Ok(match (keys.next(), keys.next()) {
        (None, _) => BucketContent::Nothing,
        (Some(key), None) if key == Some(own) => BucketContent::TestObject,
        _ => BucketContent::Files,
    })
}

fn unanswered() -> BlobError {
    BlobError::WriteError("The storage did not answer in time.".to_string())
}

/// Whether `bucket` exists; nothing is created. It fails after `limit` like [`ensure_bucket`].
pub async fn bucket_exists(
    config: &HashMap<String, String>,
    bucket: &str,
    guard: &EgressGuard,
    limit: Duration,
) -> Result<bool, BlobError> {
    let client = config_client(config, Transport::Screened(guard))?;
    let found = timeout(limit, head_bucket(&client, bucket)).await;
    found.map_err(|_| unanswered())?
}

/// Deletes `bucket` only while it holds no object; answers whether it is gone. A missing
/// bucket counts as deleted, since an earlier attempt may have deleted it already. It fails
/// after `limit` like [`ensure_bucket`].
pub async fn delete_empty(
    config: &HashMap<String, String>,
    bucket: &str,
    guard: &EgressGuard,
    limit: Duration,
) -> Result<bool, BlobError> {
    let client = config_client(config, Transport::Screened(guard))?;
    let deleted = timeout(limit, drop_empty(&client, bucket)).await;
    deleted.map_err(|_| unanswered())?
}

async fn drop_empty(client: &Client, bucket: &str) -> Result<bool, BlobError> {
    let listed = client.list_objects_v2().bucket(bucket).max_keys(1);
    let listed = listed.send().boxed().await;
    match listed {
        Ok(listed) if !listed.contents().is_empty() => return Ok(false),
        Ok(_) => {}
        Err(error) if status(&error) == Some(404) => return Ok(true),
        Err(error) => return Err(bucket_error(bucket, "list", &error)),
    }
    // A bucket with old object versions answers 409 and stays.
    match client.delete_bucket().bucket(bucket).send().boxed().await {
        Ok(_) => Ok(true),
        Err(error) if status(&error) == Some(404) => Ok(true),
        Err(error) if status(&error) == Some(409) => Ok(false),
        Err(error) => Err(bucket_error(bucket, "delete", &error)),
    }
}

/// Proves the keys of a tenant S3 storage without a bucket. A key may lack the right to
/// list buckets; a wrong key or secret is refused.
pub async fn check_keys(
    config: &HashMap<String, String>,
    guard: &EgressGuard,
) -> Result<(), BlobError> {
    let client = config_client(config, Transport::Screened(guard))?;
    let Err(error) = client.list_buckets().send().boxed().await else {
        return Ok(());
    };
    tracing::warn!(code = ?error.code(), status = ?status(&error), "tenant storage key check failed");
    let message = match error.code() {
        Some("AccessDenied") => return Ok(()),
        Some("InvalidAccessKeyId") => "The storage does not know this access key.",
        Some("SignatureDoesNotMatch") => "The secret key does not match the access key.",
        Some(_) => "The storage refused the keys. The node log has details.",
        None => "The storage could not be reached. Check the endpoint.",
    };
    Err(BlobError::WriteError(message.to_string()))
}

/// An empty object holding a path for the write of `version`.
struct Reservation {
    version: String,
    /// The object version it is, where the storage keeps versions.
    object_version: Option<String>,
}

/// A part body the SDK sends as it arrives, without buffering it.
struct PartBody {
    stream: BoxStream<'static, Result<Bytes, StreamError>>,
    size: u64,
}

impl http_body::Body for PartBody {
    type Data = Bytes;
    type Error = StreamError;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, StreamError>>> {
        self.get_mut()
            .stream
            .poll_next_unpin(context)
            .map(|item| item.map(|chunk| chunk.map(Frame::data)))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.size)
    }
}

fn required_key<'a>(config: &'a HashMap<String, String>, key: &str) -> Result<&'a str, BlobError> {
    config.get(key).map(String::as_str).ok_or_else(|| {
        BlobError::OperatorCreationFailed(format!("blob backend config is missing {key}"))
    })
}

/// A client from an S3 backend's service config, sending through the guard's shared pool.
fn config_client(
    config: &HashMap<String, String>,
    transport: Transport<'_>,
) -> Result<Client, BlobError> {
    let endpoint = required_key(config, "endpoint")?;
    let http = match transport {
        Transport::Screened(guard) => guard
            .sdk_client(endpoint)
            .map_err(|error| BlobError::OperatorCreationFailed(error.to_string()))?,
        Transport::Direct(guard) => guard.direct_sdk_client(),
    };
    build_client(config, http)
}

fn build_client(
    config: &HashMap<String, String>,
    http: SharedHttpClient,
) -> Result<Client, BlobError> {
    let endpoint = required_key(config, "endpoint")?;
    let credentials = Credentials::new(
        required_key(config, "access_key_id")?,
        required_key(config, "secret_access_key")?,
        None,
        None,
        "Aruna_v3",
    );
    // The same region the backend's opendal operator signs with.
    let region = s3_region(config, environment_variable).ok_or_else(|| {
        BlobError::OperatorCreationFailed("the S3 backend names no region".to_string())
    })?;
    let path_style = config
        .get("force_path_style")
        .is_none_or(|value| value.trim().parse::<bool>().unwrap_or(true));
    // Built without the shared config loader, so no environment or profile setting applies.
    let builder = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(region))
        .credentials_provider(credentials)
        .endpoint_url(endpoint)
        .force_path_style(path_style)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        .http_client(http);
    Ok(Client::from_conf(builder.build()))
}

async fn head_bucket(client: &Client, bucket: &str) -> Result<bool, BlobError> {
    match client.head_bucket().bucket(bucket).send().boxed().await {
        Ok(_) => Ok(true),
        Err(error) if status(&error) == Some(404) => Ok(false),
        Err(error) => Err(bucket_error(bucket, "check", &error)),
    }
}

fn location_constraint(region: &str) -> Option<BucketLocationConstraint> {
    (region != IMPLICIT_REGION).then(|| BucketLocationConstraint::from(region))
}

fn status<E>(error: &aws_sdk_s3::error::SdkError<E>) -> Option<u16> {
    error
        .raw_response()
        .map(|response| response.status().as_u16())
}

/// A short reason for a failed bucket check; the full error goes to the node log.
fn bucket_error<E>(bucket: &str, call: &str, error: &aws_sdk_s3::error::SdkError<E>) -> BlobError
where
    E: std::error::Error + Send + Sync + 'static,
{
    tracing::warn!(bucket, call, status = ?status(error), "tenant bucket check failed");
    let message = match status(error) {
        Some(403) => format!("No access to bucket `{bucket}`. Check that the key may use it."),
        Some(301) => format!("The bucket `{bucket}` is in another region."),
        Some(_) => {
            format!("The storage refused to {call} bucket `{bucket}`. The node log has details.")
        }
        None => "The storage could not be reached. Check the endpoint.".to_string(),
    };
    match status(error) {
        Some(403 | 301) => BlobError::MakeBucketError(message),
        _ => BlobError::WriteError(message),
    }
}

fn write_error<E: ProvideErrorMetadata>(call: &str, error: SdkError<E>) -> BlobError {
    BlobError::WriteError(reason(&format!("{call} multipart upload"), &error))
}

/// Names only the call, HTTP status and S3 error code: provider bodies and headers can reflect
/// signatures or signed URLs, so they never reach logs or error messages.
fn reason<E: ProvideErrorMetadata>(call: &str, error: &SdkError<E>) -> String {
    let status = match (status(error), error) {
        (Some(status), _) => status.to_string(),
        (None, SdkError::TimeoutError(_)) => "timeout".to_string(),
        (None, SdkError::DispatchFailure(_)) => "unreachable".to_string(),
        (None, _) => "none".to_string(),
    };
    format!(
        "{call}: status {status}, code {}",
        error.code().unwrap_or("none")
    )
}

/// Adds the provider's own message, which the operator of this node needs, without the key id.
fn bucket_refusal<E>(error: &SdkError<E>, config: &HashMap<String, String>) -> BlobError
where
    E: ProvideErrorMetadata,
{
    let key_id = config.get("access_key_id").map_or("", String::as_str);
    let message = error.message().unwrap_or("none").replace(key_id, "***");
    let reason = reason("create bucket", error);
    BlobError::MakeBucketError(format!("{reason}, message {message}"))
}

/// A refused copy: a source that lost its ETag, a storage that cannot copy, or another error.
fn copy_error<E>(call: &str, error: aws_sdk_s3::error::SdkError<E>) -> BlobError
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
{
    match status(&error) {
        Some(412) => BlobError::IntegrityCheckFailed("the source lost its ETag".into()),
        // Only a refusal of the call itself says the storage cannot copy.
        Some(501) => BlobError::CopyUnsupported,
        _ if error.code() == Some("NotImplemented") => BlobError::CopyUnsupported,
        _ => write_error(call, error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::error::{ErrorMetadata, SdkError};
    use aws_sdk_s3::primitives::SdkBody;
    use aws_smithy_runtime_api::client::http::{
        HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
    };
    use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    const TIMEOUT: Duration = Duration::from_secs(30);
    /// Fails a test whose call no deadline ends; on paused time it passes at once.
    const HANG_CAP: Duration = Duration::from_secs(3600);

    // A ConstructionFailure here means the client has no HTTPS connector.
    #[tokio::test]
    async fn https_connector_present() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });

        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        let (endpoint, http) = (format!("https://{addr}"), guard.direct_sdk_client());
        let client = create_s3_client(&endpoint, None, "key", "secret", true, http)
            .await
            .unwrap();

        let err = client
            .get_bucket_location()
            .bucket("bucket")
            .send()
            .await
            .expect_err("handshake against a closed socket must fail");

        assert!(matches!(err, SdkError::DispatchFailure(_)), "{err:?}");
    }

    /// Answers every request with `status`, an S3 error `code` and a message reflecting a signature.
    async fn answering(status: &'static str, code: &'static str) -> String {
        let text = "<Message>X-Amz-Signature=leaked</Message>";
        serving(status, format!("<Error><Code>{code}</Code>{text}</Error>")).await
    }

    /// Answers every request with `status` and `body`.
    async fn serving(status: &'static str, body: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buffer = vec![0u8; 8192];
                let _ = stream.read(&mut buffer).await;
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        format!("http://{addr}")
    }

    fn endpoint_config(endpoint: String) -> HashMap<String, String> {
        HashMap::from([
            ("endpoint".to_string(), endpoint),
            ("region".to_string(), "us-east-1".to_string()),
            ("access_key_id".to_string(), "key".to_string()),
            ("secret_access_key".to_string(), "secret".to_string()),
        ])
    }

    #[tokio::test]
    async fn missing_bucket_deleted() {
        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        // An earlier attempt deleted the bucket, so the cleanup is done.
        let gone = endpoint_config(answering("404 Not Found", "NoSuchBucket").await);
        let deleted = delete_empty(&gone, "team-a-x", &guard, TIMEOUT).await;
        assert_eq!(deleted, Ok(true));
        // Any other refusal stays an error, so the cleanup is tried again.
        let denied = endpoint_config(answering("403 Forbidden", "AccessDenied").await);
        let refused = delete_empty(&denied, "team-a-x", &guard, TIMEOUT).await;
        assert!(refused.is_err());
    }

    #[tokio::test]
    async fn refused_names_differ() {
        // A refused name is told apart from a storage in trouble, so another name can be tried.
        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        for (status, code, refused) in [
            ("403 Forbidden", "AccessDenied", true),
            ("301 Moved Permanently", "PermanentRedirect", true),
            ("400 Bad Request", "InvalidRequest", false),
        ] {
            let config = endpoint_config(answering(status, code).await);
            let ensured = ensure_bucket(&config, "lab-2", &guard, TIMEOUT).await;
            let named = matches!(ensured, Err(BlobError::MakeBucketError(_)));
            assert_eq!(named, refused, "{status}: {ensured:?}");
            assert!(ensured.is_err());
        }
    }

    #[tokio::test]
    async fn tells_bucket_content() {
        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        let own = "aruna/_aruna_backend_probe/01J";
        let listing = |keys: &[&str]| {
            let file = |key: &&str| format!("<Contents><Key>{key}</Key><Size>1</Size></Contents>");
            let files: String = keys.iter().map(file).collect();
            format!("<ListBucketResult>{files}</ListBucketResult>")
        };
        for (keys, content) in [
            (&[][..], BucketContent::Nothing),
            (&[own][..], BucketContent::TestObject),
            // Files count wherever they lie, also ones named like a test object.
            (&["backups/data"][..], BucketContent::Files),
            (
                &["aruna/_aruna_backend_probe.json"][..],
                BucketContent::Files,
            ),
            (&[own, "z"][..], BucketContent::Files),
        ] {
            let config = endpoint_config(serving("200 OK", listing(keys)).await);
            let found = bucket_content(&config, ("lab-2", own), &guard, TIMEOUT).await;
            assert_eq!(found, Ok(content), "{keys:?}");
        }
        for keys in [&[][..], &[own][..]] {
            let cut = "<IsTruncated>true</IsTruncated></ListBucketResult>";
            let body = listing(keys).replace("</ListBucketResult>", cut);
            let config = endpoint_config(serving("200 OK", body).await);
            let found = bucket_content(&config, ("lab-2", own), &guard, TIMEOUT).await;
            assert_eq!(found, Ok(BucketContent::Files), "{keys:?}");
        }
        // Without a listing nobody knows: a refusal names a foreign bucket, trouble is tried again.
        let denied = endpoint_config(answering("403 Forbidden", "AccessDenied").await);
        let found = bucket_content(&denied, ("lab-2", own), &guard, TIMEOUT).await;
        assert!(matches!(found, Err(BlobError::MakeBucketError(_))));
        let broken = endpoint_config(serving("200 OK", "no listing".to_string()).await);
        let found = bucket_content(&broken, ("lab-2", own), &guard, TIMEOUT).await;
        assert!(matches!(found, Err(BlobError::WriteError(_))));
    }

    #[tokio::test]
    async fn silent_storage_ends() {
        // The storage accepts the connection and never answers.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = endpoint_config(format!("http://{}", listener.local_addr().unwrap()));
        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        let limit = Duration::from_millis(50);
        let ensured = capped(ensure_bucket(&config, "lab-2", &guard, limit)).await;
        assert_eq!(ensured, Err(unanswered()));
        let found = capped(bucket_exists(&config, "lab-2", &guard, limit)).await;
        assert_eq!(found, Err(unanswered()));
        let deleted = capped(delete_empty(&config, "lab-2", &guard, limit)).await;
        assert_eq!(deleted, Err(unanswered()));
    }

    #[tokio::test]
    async fn hides_provider_message() {
        let guard = EgressGuard::new(aruna_core::egress::EgressPolicy::loopback()).unwrap();
        let config = HashMap::from([
            (
                "endpoint".to_string(),
                answering("403 Forbidden", "AccessDenied").await,
            ),
            ("region".to_string(), "us-east-1".to_string()),
            ("access_key_id".to_string(), "key".to_string()),
            ("secret_access_key".to_string(), "secret".to_string()),
        ]);
        let transport = Transport::Screened(&guard);
        let native =
            NativeMultipart::from_config(&config, "bucket", "", transport, TIMEOUT).unwrap();
        let errors = [
            native.create("a").await.unwrap_err(),
            native
                .complete("a", "u", &[(1, "e".into())], false)
                .await
                .unwrap_err(),
            native.abort("a", "u").await.unwrap_err(),
            native.abort_path("a").await.unwrap_err(),
            native.reserve("a", "v").await.unwrap_err(),
        ];
        for error in errors {
            let text = error.to_string();
            assert!(text.contains("status 403, code AccessDenied"), "{text}");
            assert!(!text.contains("leaked"), "{text}");
        }
    }

    #[test]
    fn bucket_refusal_named() {
        let error = ErrorMetadata::builder()
            .code("InvalidAccessKeyId")
            .message("no key AKIDTEST")
            .build();
        let raw = HttpResponse::new(403.try_into().unwrap(), SdkBody::empty());
        let config = HashMap::from([("access_key_id".to_string(), "AKIDTEST".to_string())]);
        assert_eq!(
            bucket_refusal(&SdkError::service_error(error, raw), &config).reason(),
            "create bucket: status 403, code InvalidAccessKeyId, message no key ***"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reserve_times_out() {
        // The provider holds the reservation PUT and shows no reservation afterwards.
        let (native, mut received) =
            provider(|method| (method == "HEAD").then(|| reply(404, None)));
        let refused = BlobError::WriteError("timed out reserving the path".into());
        assert_eq!(capped(native.reserve("a", "v")).await, Err(refused));
        assert_eq!(methods(&mut received), ["PUT", "HEAD"]);
    }

    #[tokio::test(start_paused = true)]
    async fn late_reservation_held() {
        // The provider stored the reservation but answered too late: only an empty file of this
        // version counts as reserved, one of another write does not.
        let (own, mut received) =
            provider(|method| (method == "HEAD").then(|| reply(200, Some("v"))));
        assert_eq!(capped(own.reserve("a", "v")).await, Ok(()));
        assert_eq!(methods(&mut received), ["PUT", "HEAD"]);

        let (other, mut received) =
            provider(|method| (method == "HEAD").then(|| reply(200, Some("w"))));
        let refused = BlobError::WriteError("timed out reserving the path".into());
        assert_eq!(capped(other.reserve("a", "v")).await, Err(refused));
        assert_eq!(methods(&mut received), ["PUT", "HEAD"]);
    }

    #[tokio::test(start_paused = true)]
    async fn reservation_checks_bounded() {
        // A held HEAD ends the check; a held DELETE ends the removal of a found reservation.
        let (native, mut received) = provider(|_| None);
        let unread = BlobError::ReadError("timed out reading the reservation".into());
        assert_eq!(capped(native.holds("a", "v")).await, Err(unread));
        assert_eq!(methods(&mut received), ["HEAD"]);

        let (native, mut received) =
            provider(|method| (method == "HEAD").then(|| reply(200, Some("v"))));
        let undeleted = BlobError::DeleteError("timed out deleting the reservation".into());
        assert_eq!(capped(native.unreserve("a", "v")).await, Err(undeleted));
        assert_eq!(methods(&mut received), ["HEAD", "DELETE"]);
    }

    #[tokio::test(start_paused = true)]
    async fn older_reservation_goes() {
        // Below a deleted file lies the reservation of the write that first took the path.
        let held = |method: &str| match method {
            "HEAD" => Some(reply(200, Some("01B"))),
            _ => Some(reply(204, None)),
        };
        for (version, methods_sent) in [
            ("01A", vec!["HEAD"]),
            ("01B", vec!["HEAD", "DELETE"]),
            ("01C", vec!["HEAD", "DELETE"]),
        ] {
            let (native, mut received) = provider(held);
            assert_eq!(capped(native.unreserve_older("a", version)).await, Ok(()));
            assert_eq!(methods(&mut received), methods_sent, "{version}");
        }
        let (native, mut received) = provider(held);
        assert_eq!(capped(native.unreserve("a", "01C")).await, Ok(()));
        assert_eq!(methods(&mut received), ["HEAD"]);
    }

    async fn capped<F: Future>(call: F) -> F::Output {
        let ended = timeout(HANG_CAP, call).await;
        ended.expect("a deadline must end the call")
    }

    /// The methods the provider received so far, in order.
    fn methods(received: &mut UnboundedReceiver<String>) -> Vec<String> {
        std::iter::from_fn(|| received.try_recv().ok()).collect()
    }

    /// A client whose provider answers in memory. Each method gets `answer`; a method without
    /// one is held unanswered. Every received method goes to the returned channel.
    fn provider(
        answer: fn(&str) -> Option<HttpResponse>,
    ) -> (NativeMultipart, UnboundedReceiver<String>) {
        let (sender, received) = unbounded_channel();
        let connector = SharedHttpConnector::new(Answering { answer, sender });
        let http = http_client_fn(move |_, _| connector.clone());
        let config = HashMap::from([
            ("endpoint".to_string(), "http://provider.test".to_string()),
            ("region".to_string(), "us-east-1".to_string()),
            ("access_key_id".to_string(), "key".to_string()),
            ("secret_access_key".to_string(), "secret".to_string()),
        ]);
        let native = NativeMultipart::with_http(&config, http, TIMEOUT).unwrap();
        (native, received)
    }

    /// An empty S3 answer; with a version it is the empty reservation file of that version.
    fn reply(status: u16, version: Option<&'static str>) -> HttpResponse {
        let status = status.try_into().unwrap();
        let mut response = HttpResponse::new(status, SdkBody::empty());
        response.headers_mut().insert("content-length", "0");
        if let Some(version) = version {
            response
                .headers_mut()
                .insert("x-amz-meta-aruna-reservation", version);
            response.headers_mut().insert("x-amz-version-id", "7");
        }
        response
    }

    #[derive(Debug)]
    struct Answering {
        answer: fn(&str) -> Option<HttpResponse>,
        sender: UnboundedSender<String>,
    }

    impl HttpConnector for Answering {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let method = request.method().to_string();
            let reply = (self.answer)(&method);
            let _ = self.sender.send(method);
            match reply {
                Some(response) => HttpConnectorFuture::new(async move { Ok(response) }),
                None => HttpConnectorFuture::new(std::future::pending()),
            }
        }
    }

    #[test]
    fn composes_multipart_etag() {
        // Two parts of "a" and "b": the provider ETag is md5(md5(a) ++ md5(b)) with "-2".
        let part = |bytes: &[u8]| format!("\"{}\"", hex::encode(md5::compute(bytes).0));
        let etags = [(1, part(b"a")), (2, part(b"b"))];
        let joined = [md5::compute(b"a").0, md5::compute(b"b").0].concat();
        let expected = format!("{}-2", hex::encode(md5::compute(joined).0));

        assert_eq!(multipart_etag(&etags), Some(expected));
        assert_eq!(multipart_etag(&[(1, "\"kms-tag\"".to_string())]), None);
    }

    #[test]
    fn omits_default_constraint() {
        // us-east-1 must stay implicit; every other region must be named.
        assert!(location_constraint("us-east-1").is_none());
        assert_eq!(
            location_constraint("eu-central-1"),
            Some(BucketLocationConstraint::EuCentral1)
        );
    }
}
