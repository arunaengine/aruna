//! Answers S3 reads of a run's input view: listings and ranged heads and gets of the exact
//! versions the run captured. The view takes no writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::storage::backend_import::ObjectIfMatch;
use aruna_ops_data::s3::object::visible::is_sealed;
use aruna_ops_work::jobs::workflow::input_view::{
    LoadViewOperation, LoadedView, MAX_VIEW_KEYS, ReadManifestOperation, ShowNodeOperation,
    ViewEntry, ViewEntryOperation, ViewError, ViewFrom, ViewLister, ViewLocality, decode_token,
    encode_token, names_manifest, view_bucket,
};
use aruna_runner::driver::drive;
use aruna_runner::position::{open_cursor, seal_cursor};
use percent_encoding::utf8_percent_encode;
use s3s::dto::{
    CommonPrefix, ETag, ETagCondition, EncodingType, GetObjectInput, GetObjectOutput,
    HeadBucketOutput, HeadObjectInput, HeadObjectOutput, ListObjectsV2Input, ListObjectsV2Output,
    Object, ObjectStorageClass, StreamingBlob, Timestamp,
};
use s3s::{S3Response, S3Result, s3_error};

use super::object::object_range_request;
use super::reads::{ReadConditions, requested_part};
use super::{ArunaS3Service, URL_ENCODE_SET};

/// The run whose input view a request reads; the access check sets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InputView {
    pub(crate) job_id: JobId,
}

fn view_error(error: ViewError) -> s3s::S3Error {
    match error {
        ViewError::NotFound => s3_error!(NoSuchKey, "The specified key does not exist."),
        ViewError::Denied => s3_error!(AccessDenied, "The input read is denied"),
        ViewError::Unavailable(_)
        | ViewError::MissingVersion
        | ViewError::Locked
        | ViewError::KeyRequired
        | ViewError::AmbiguousTree => {
            s3_error!(ServiceUnavailable, "The input source is unavailable")
        }
    }
}

/// A view entry keeps no part records of its captured version, so it serves no part reads.
fn refuse_parts(part_number: Option<i32>, ranged: bool) -> S3Result<()> {
    match requested_part(part_number, ranged)? {
        Some(_) => Err(s3_error!(
            NotImplemented,
            "A job input view serves no part reads"
        )),
        None => Ok(()),
    }
}

/// `If-Match` holds for `*` or for the entry's own ETag.
fn matches(condition: Option<&ETagCondition>, entry: &ViewEntry) -> bool {
    match condition {
        None | Some(ETagCondition::Any) => true,
        Some(ETagCondition::ETag(etag)) => etag.value() == entry.etag(),
    }
}

fn check_version(entry: &ViewEntry, version_id: Option<&str>) -> S3Result<()> {
    match version_id {
        Some(version) if version != entry.captured.version_id.to_string() => Err(s3_error!(
            NoSuchVersion,
            "The specified version does not exist."
        )),
        _ => Ok(()),
    }
}

impl ArunaS3Service {
    async fn view_record(&self, view: InputView) -> S3Result<LoadedView> {
        let serving_realm = self.state.node_and_realm().map(|(_, realm)| realm);
        drive(
            LoadViewOperation::new(view.job_id, serving_realm),
            &self.state,
        )
        .await
        .map_err(|error| match error {
            ViewError::NotFound => s3_error!(NoSuchBucket, "The specified bucket does not exist."),
            _ => s3_error!(ServiceUnavailable, "The run could not be read"),
        })
    }

    fn view_entry<'a>(entries: &'a [ViewEntry], key: &str) -> S3Result<&'a ViewEntry> {
        entries
            .iter()
            .find(|entry| entry.key == key)
            .ok_or_else(|| s3_error!(NoSuchKey, "The specified key does not exist."))
    }

    /// Checks the creator may still read one entry, at its source.
    async fn head_entry(&self, loaded: &LoadedView, entry: &ViewEntry) -> Result<(), ViewError> {
        let head = ViewEntryOperation::head(loaded.creator.clone(), entry.clone(), self.node_id);
        drive(head, &self.state).await.map(|_| ())
    }

    /// The run's cache manifest and its ETag.
    async fn view_manifest(&self, loaded: &LoadedView) -> S3Result<(bytes::Bytes, String)> {
        let manifest = ReadManifestOperation::new(
            loaded.creator.clone(),
            loaded.entries.clone(),
            self.node_id,
        );
        let body = drive(manifest, &self.state)
            .await
            .map_err(view_error)?
            .ok_or_else(|| s3_error!(NoSuchKey, "The specified key does not exist."))?;
        let etag = blake3::hash(&body).to_hex().to_string();
        Ok((bytes::Bytes::from(body), etag))
    }

    fn view_modified(record: &JobRecord) -> Timestamp {
        let created =
            std::time::UNIX_EPOCH + std::time::Duration::from_millis(record.created_at_ms);
        Timestamp::from(created)
    }

    pub(super) async fn view_head_bucket(
        &self,
        view: InputView,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        self.view_record(view).await?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    pub(super) async fn view_list(
        &self,
        view: InputView,
        input: ListObjectsV2Input,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let loaded = self.view_record(view).await?;
        let bucket = view_bucket(view.job_id);
        let prefix = input.prefix.clone().unwrap_or_default();
        let max_keys = match input.max_keys {
            Some(max_keys) => usize::try_from(max_keys)
                .map_err(|_| s3_error!(InvalidArgument, "max-keys must be non-negative"))?
                .min(MAX_VIEW_KEYS),
            None => MAX_VIEW_KEYS,
        };
        // A sealed token resumes among entries the caller may not see, bound to this view.
        let invalid = || s3_error!(InvalidArgument, "The continuation token is invalid");
        let from = match input.continuation_token.as_deref() {
            Some(token) if is_sealed(token) => match open_cursor::<(String, ViewFrom)>(token) {
                Some((owner, from)) if owner == bucket => Some(from),
                _ => return Err(invalid()),
            },
            Some(token) => Some(ViewFrom::After(
                decode_token(&bucket, token).ok_or_else(invalid)?,
            )),
            None => input.start_after.clone().map(ViewFrom::After),
        };
        // Each candidate is authorized in key order from the position, as a HEAD of it would be.
        let scope = (prefix.as_str(), input.delimiter.as_deref());
        let mut lister = ViewLister::new(&loaded.entries, scope, from, max_keys);
        while let Some(entry) = lister.candidate() {
            let show = ShowNodeOperation::entry(
                loaded.creator.clone(),
                entry.clone(),
                self.node_id,
                ViewLocality::AnyNode,
            );
            let shown = drive(show, &self.state).await.map_err(view_error)?;
            lister.answer(shown);
        }
        let page = lister.finish();
        let next_continuation_token = match &page.next {
            Some(ViewFrom::After(marker)) => Some(encode_token(&bucket, marker)),
            Some(from) => Some(
                seal_cursor(&(bucket.clone(), from.clone()))
                    .ok_or_else(|| s3_error!(InternalError, "The view cursor was not sealed"))?,
            ),
            None => None,
        };
        let encode = |value: &str| match &input.encoding_type {
            Some(kind) if kind.as_str() == EncodingType::URL => {
                utf8_percent_encode(value, URL_ENCODE_SET).to_string()
            }
            _ => value.to_string(),
        };
        let mut contents = Vec::with_capacity(page.objects.len());
        for index in &page.objects {
            let entry = &loaded.entries[*index];
            contents.push(Object {
                key: Some(encode(&entry.key)),
                size: i64::try_from(entry.captured.bytes).ok(),
                e_tag: Some(ETag::Strong(entry.etag())),
                last_modified: Some(Self::view_modified(&loaded.record)),
                storage_class: Some(ObjectStorageClass::from_static(
                    ObjectStorageClass::STANDARD,
                )),
                ..Default::default()
            });
        }
        let prefixes: Vec<CommonPrefix> = page
            .prefixes
            .iter()
            .map(|prefix| CommonPrefix {
                prefix: Some(encode(prefix)),
            })
            .collect();
        let key_count = contents.len() + prefixes.len();
        let output = ListObjectsV2Output {
            name: Some(bucket.clone()),
            prefix: Some(encode(&prefix)),
            delimiter: input.delimiter.clone(),
            encoding_type: input.encoding_type.clone(),
            max_keys: i32::try_from(max_keys).ok(),
            key_count: i32::try_from(key_count).ok(),
            is_truncated: Some(page.next.is_some()),
            continuation_token: input.continuation_token.clone(),
            next_continuation_token,
            start_after: input.start_after.clone(),
            contents: Some(contents),
            common_prefixes: Some(prefixes),
            ..Default::default()
        };
        Ok(S3Response::new(output))
    }

    pub(super) async fn view_head(
        &self,
        view: InputView,
        input: HeadObjectInput,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        refuse_parts(input.part_number, input.range.is_some())?;
        let loaded = self.view_record(view).await?;
        if names_manifest(&loaded.entries, &input.key) {
            let (body, etag) = self.view_manifest(&loaded).await?;
            return Ok(S3Response::new(HeadObjectOutput {
                content_length: i64::try_from(body.len()).ok(),
                content_type: Some("application/json".to_string()),
                e_tag: Some(ETag::Strong(etag)),
                last_modified: Some(Self::view_modified(&loaded.record)),
                ..Default::default()
            }));
        }
        let entry = Self::view_entry(&loaded.entries, &input.key)?;
        self.head_entry(&loaded, entry).await.map_err(view_error)?;
        check_version(entry, input.version_id.as_deref())?;
        let held = |_: &ObjectIfMatch| matches(input.if_match.as_ref(), entry);
        let (etag, modified) = (
            ETag::Strong(entry.etag()),
            Self::view_modified(&loaded.record),
        );
        ReadConditions::from(&input).check(held, Some(&etag), Some(&modified))?;
        let slice = (input.range.map(object_range_request))
            .map(|range| range.resolve(entry.captured.bytes))
            .transpose()
            .map_err(|_| s3_error!(InvalidRange, "The requested range is not satisfiable"))?;
        Ok(S3Response::new(HeadObjectOutput {
            accept_ranges: Some("bytes".to_string()),
            content_length: (slice.as_ref())
                .map(|slice| slice.content_length)
                .or(i64::try_from(entry.captured.bytes).ok()),
            content_range: slice.as_ref().map(|slice| slice.content_range.clone()),
            e_tag: Some(ETag::Strong(entry.etag())),
            last_modified: Some(Self::view_modified(&loaded.record)),
            version_id: Some(entry.captured.version_id.to_string()),
            ..Default::default()
        }))
    }

    pub(super) async fn view_get(
        &self,
        view: InputView,
        input: GetObjectInput,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        refuse_parts(input.part_number, input.range.is_some())?;
        let loaded = self.view_record(view).await?;
        if names_manifest(&loaded.entries, &input.key) {
            if input.range.is_some() {
                return Err(s3_error!(NotImplemented, "The file list is read whole"));
            }
            let (body, etag) = self.view_manifest(&loaded).await?;
            return Ok(S3Response::new(GetObjectOutput {
                content_length: i64::try_from(body.len()).ok(),
                content_type: Some("application/json".to_string()),
                e_tag: Some(ETag::Strong(etag)),
                last_modified: Some(Self::view_modified(&loaded.record)),
                body: Some(StreamingBlob::from(body)),
                ..Default::default()
            }));
        }
        let entry = Self::view_entry(&loaded.entries, &input.key)?;
        let version = check_version(entry, input.version_id.as_deref());
        let held = |_: &ObjectIfMatch| matches(input.if_match.as_ref(), entry);
        let (etag, modified) = (
            ETag::Strong(entry.etag()),
            Self::view_modified(&loaded.record),
        );
        let conditions = ReadConditions::from(&input).check(held, Some(&etag), Some(&modified));
        let resolved = input
            .range
            .map(object_range_request)
            .map(|range| range.resolve(entry.captured.bytes))
            .transpose()
            .map_err(|_| s3_error!(InvalidRange, "The requested range is not satisfiable"));
        // Check rights before answering 304, 412, 416 or NoSuchVersion without reading bytes.
        if version.is_err() || conditions.is_err() || resolved.is_err() {
            self.head_entry(&loaded, entry).await.map_err(view_error)?;
        }
        version?;
        conditions?;
        let resolved = resolved?;
        let range = resolved.as_ref().map(|resolved| resolved.range.clone());
        let read =
            ViewEntryOperation::read(loaded.creator.clone(), entry.clone(), self.node_id, range);
        let blob = drive(read, &self.state)
            .await
            .map_err(view_error)?
            .ok_or_else(|| s3_error!(ServiceUnavailable, "The input source is unavailable"))?;
        let length = match &resolved {
            Some(resolved) => resolved.content_length,
            None => i64::try_from(entry.captured.bytes).unwrap_or(i64::MAX),
        };
        let output = GetObjectOutput {
            body: Some(StreamingBlob::wrap(blob)),
            accept_ranges: Some("bytes".to_string()),
            content_length: Some(length),
            content_range: resolved
                .as_ref()
                .map(|resolved| resolved.content_range.clone()),
            e_tag: Some(ETag::Strong(entry.etag())),
            last_modified: Some(Self::view_modified(&loaded.record)),
            version_id: Some(entry.captured.version_id.to_string()),
            ..Default::default()
        };
        Ok(match resolved.is_some() {
            true => S3Response::with_status(output, http::StatusCode::PARTIAL_CONTENT),
            false => S3Response::new(output),
        })
    }
}
