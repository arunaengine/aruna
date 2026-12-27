//! Serves the S3 object reads: get, head and the object attributes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::attributes::{
    RequestedAttributes, attributes_checksum, attributes_output, attributes_parts, parse_max_parts,
    parse_part_marker,
};
use super::object::object_range_request;
use super::response::{
    ApplyKept, attach_reference_refresh, full_object_checksums, reference_metadata_refresh,
};
use super::view::InputView;
use super::{ArunaS3Service, forward};
use crate::object_key::ObjectKey;
use crate::s3::auth::DelegatedRequest;
use crate::s3::browse::wants_index;
use crate::s3::checksum::{
    ApplyChecksums, ChecksumSelection, checksum_mode_enabled, encode_checksums,
};
use crate::s3::error::IntoS3Error;
use crate::s3::util::{
    checksum_response_hashes, location_sse, map_checksum_type, parse_part_number, parse_version_id,
    reject_sse,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::ObjectIfMatch;
use aruna_core::structs::storage::blob::{BucketInfo, UserAccess};
use aruna_core::structs::storage::distribution::delegation::COPY_CONTEXT_HEADER;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_ops_data::distribution::held::record_only;
use aruna_ops_data::distribution::routing::read_coordinator;
use aruna_ops_data::s3::object::attributes::{
    GetAttributesInput, GetAttributesOperation, PartSelection,
};
use aruna_ops_data::s3::object::head::HeadObjectOperation;
use aruna_ops_data::s3::object::member::read::MemberRead;
use aruna_ops_data::transfer::read::{GetRoutedOperation, KeyedReadOperation, ObjectInfoOperation};
use aruna_runner::driver::drive;
use s3s::dto::{
    ETag, ETagCondition, GetObjectAttributesInput, GetObjectAttributesOutput, GetObjectInput,
    GetObjectOutput, HeadObjectInput, HeadObjectOutput, PartNumber, StreamingBlob, Timestamp,
    TimestampFormat,
};
use s3s::{S3ErrorCode, S3Request, S3Response, S3Result, s3_error};
use tracing::{debug, error};
use ulid::Ulid;

#[tracing::instrument(err, skip(adapter, req))]
pub(super) async fn get_object(
    adapter: &ArunaS3Service,
    req: S3Request<GetObjectInput>,
) -> S3Result<S3Response<GetObjectOutput>> {
    if let Some(view) = req.extensions.get::<InputView>().copied() {
        return adapter.view_get(view, req.input).await;
    }
    debug!(
        bucket = %req.input.bucket,
        key = %req.input.key,
        "Received GET Request"
    );

    let user_access = req.extensions.get::<UserAccess>().cloned().ok_or_else(|| {
        error!(error = "Missing user context");
        s3_error!(UnexpectedContent, "Missing user context")
    })?;
    reject_sse(
        req.input.sse_customer_algorithm.is_some()
            || req.input.sse_customer_key.is_some()
            || req.input.sse_customer_key_md5.is_some(),
    )?;
    let bucket_info = req.extensions.get::<BucketInfo>().cloned();
    if user_access.user_identity.is_nil() && wants_index(&req.headers, &req.input.key) {
        let group_id = bucket_info
            .as_ref()
            .map(|bucket_info| bucket_info.group_id)
            .unwrap_or(user_access.group_id);
        return adapter
            .folder_index(&req.extensions, group_id, &req.input.bucket, &req.input.key)
            .await;
    }
    let requested_range = req.input.range;
    let part_number = requested_part(req.input.part_number, requested_range.is_some())?;
    let conditions = ReadConditions::from(&req.input);
    let link_read = (requested_range, conditions.clone());
    let version_id = parse_version_id(req.input.version_id)?;
    let bucket = req.input.bucket;
    let key = req.input.key;
    let response_bucket = bucket.clone();
    let response_key = key.clone();
    let member_key = forward::reads::member_key(
        false,
        (&bucket, &key, version_id),
        req.uri.query(),
        &req.headers,
    );
    let answer = adapter
        .member_read(
            &req.extensions,
            &user_access,
            bucket_info.as_ref(),
            member_key.clone(),
        )
        .await?;
    let stale = match answer {
        MemberRead::Remote { body, stale } => {
            adapter
                .record_touch(
                    &user_access.access_key,
                    &response_bucket,
                    &response_key,
                    "read",
                )
                .await;
            let mut response = forward::reads::forwarded_get(body);
            forward::reads::mark_stale(&mut response.headers, stale.as_slice());
            return Ok(response);
        }
        MemberRead::Local(stale) => stale,
    };
    let catching_up = adapter
        .read_scope(bucket_info.as_ref(), &key, false)
        .await?;

    // A part read pins the version it measured, so its bounds and bytes are of one version.
    let (version_id, part) = match part_number {
        Some(number) => {
            let selected = adapter.select_part(&bucket, &key, version_id, number);
            let (resolved, part) = selected.await?;
            (resolved.or(version_id), Some(part))
        }
        None => (version_id, None),
    };

    let input = aruna_ops_data::s3::object::get::GetObjectInput {
        bucket,
        key,
        version_id,
        range: read_range(part.as_ref(), requested_range),
        group_id: bucket_info
            .as_ref()
            .map(|bucket_info| bucket_info.group_id)
            .unwrap_or(user_access.group_id),
        user_identity: user_access.user_identity,
        realm_id: adapter.realm_id,
        node_id: adapter.node_id,
    };

    // A device holds version records without their bytes, so a local miss
    // continues against the realm's holders instead of failing here.
    let restrictions = user_access.path_restrictions.clone();
    let token = adapter.token_read(&req.extensions);
    let encrypted = req.extensions.get::<DelegatedRequest>().is_some()
        && adapter.bucket_encrypted(&response_bucket).await?;
    let result = match req.extensions.get::<ObjectKey>() {
        Some(ObjectKey(Ok(Some(private)))) => {
            let (private, limits) = (private.clone(), &adapter.rocrate_limits);
            let read = KeyedReadOperation::new(input, restrictions, private, limits);
            drive(read, &adapter.state).await
        }
        _ => {
            let read = GetRoutedOperation::new(input, restrictions, token);
            drive(read, &adapter.state).await
        }
    };
    // A link is read at its target, under the caller's own rights there.
    if let Err(aruna_ops_data::s3::object::get::GetObjectError::Link(linked)) = &result {
        let bucket = response_bucket.as_str();
        let response = adapter
            .follow_get(
                (&user_access, req.extensions.get::<AuthContext>()),
                bucket,
                linked,
                link_read,
            )
            .await?;
        adapter
            .record_touch(
                &user_access.access_key,
                &response_bucket,
                &response_key,
                "read",
            )
            .await;
        return Ok(response);
    }
    let result = result.map_err(IntoS3Error::into_s3_error);
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            if let Some(range_id) = stale {
                return Err(forward::reads::stale_error(error, range_id));
            }
            let caller = (&user_access, bucket_info.as_ref());
            let miss = adapter.missed_read(&req.extensions, caller, member_key, &error);
            return match miss.await? {
                MemberRead::Remote { body, .. } => {
                    adapter
                        .record_touch(
                            &user_access.access_key,
                            &response_bucket,
                            &response_key,
                            "read",
                        )
                        .await;
                    Ok(forward::reads::forwarded_get(body))
                }
                // While the coordinator cannot answer, this copy's miss stands, marked.
                MemberRead::Local(Some(range_id)) => {
                    Err(forward::reads::stale_error(error, range_id))
                }
                MemberRead::Local(None) => Err(forward::catch_up_miss(
                    error,
                    catching_up,
                    bucket_info.as_ref(),
                )),
            };
        }
    };
    adapter
        .record_touch(
            &user_access.access_key,
            &response_bucket,
            &response_key,
            "read",
        )
        .await;

    let version_id = result.version_id;
    let resolved_range = result.resolved_range.clone();
    let reader = aruna_core::structs::identity::auth::AuthContext {
        user_id: user_access.user_identity,
        realm_id: adapter.realm_id,
        path_restrictions: user_access.path_restrictions.clone(),
        session: None,
    };
    let reference_refresh = reference_metadata_refresh(
        response_bucket,
        response_key,
        &result,
        adapter.node_id,
        reader,
    );
    let response_fields = adapter.build_response_fields(
        result.location.as_ref(),
        Some(&result.info),
        Some(&result.metadata),
        result.source_metadata.as_ref(),
        result.last_refresh,
        None,
    );
    // Decided before the body streams; a refused read drops the opened stream unread.
    let held = |condition: &ObjectIfMatch| result.matches_if_match(condition);
    let modified = response_fields.last_modified.as_ref();
    conditions.check(held, response_fields.e_tag.as_ref(), modified)?;
    let blob = if let Some(refresh) = reference_refresh {
        attach_reference_refresh(result.blob, adapter.state.clone(), refresh)
    } else {
        result.blob
    };
    let content = StreamingBlob::wrap(blob);
    let mut output = GetObjectOutput {
        server_side_encryption: location_sse(result.location.as_ref()),
        body: Some(content),
        accept_ranges: resolved_range.as_ref().map(|_| "bytes".to_string()),
        content_length: resolved_range
            .as_ref()
            .map(|range| range.content_length)
            .or(response_fields.content_length),
        content_range: resolved_range
            .as_ref()
            .map(|range| range.content_range.clone()),
        content_type: response_fields.content_type,
        e_tag: response_fields.e_tag,
        last_modified: response_fields.last_modified,
        metadata: response_fields.metadata,
        parts_count: parts_count(part.as_ref()),
        version_id: version_id.map(|version_id| version_id.to_string()),
        ..Default::default()
    };
    output.apply_kept(response_fields.kept);
    if checksum_mode_enabled(&req.headers) {
        full_object_checksums(&mut output, &result.info);
    }

    let mut response = match resolved_range.is_some() {
        true => S3Response::with_status(output, http::StatusCode::PARTIAL_CONTENT),
        false => S3Response::new(output),
    };
    // A member copying this version through here keeps its placement refs and encryption.
    let encrypted = encrypted || result.holder_encrypted;
    let kept = (&result.source_policies[..], encrypted);
    if let Some(value) = forward::copy_policies(&req.extensions, kept) {
        (response.headers).insert(COPY_CONTEXT_HEADER, value);
    }
    forward::reads::mark_stale(&mut response.headers, stale.as_slice());
    Ok(response)
}

#[tracing::instrument(err, skip(adapter, req))]
pub(super) async fn get_object_attributes(
    adapter: &ArunaS3Service,
    req: S3Request<GetObjectAttributesInput>,
) -> S3Result<S3Response<GetObjectAttributesOutput>> {
    if req.extensions.get::<InputView>().is_some() {
        return Err(s3_error!(
            NotImplemented,
            "The inputs of a run answer HeadObject for their size"
        ));
    }
    debug!(
        bucket = %req.input.bucket,
        key = %req.input.key,
        "Received GET OBJECT ATTRIBUTES Request"
    );

    let user_access = req.extensions.get::<UserAccess>().cloned().ok_or_else(|| {
        error!(error = "Missing user context");
        s3_error!(UnexpectedContent, "Missing user context")
    })?;
    reject_sse(
        req.input.sse_customer_algorithm.is_some()
            || req.input.sse_customer_key.is_some()
            || req.input.sse_customer_key_md5.is_some(),
    )?;

    let requested = RequestedAttributes::from_request(&req.input.object_attributes)?;
    let requested_part_marker = req.input.part_number_marker;
    let part_number_marker = parse_part_marker(requested_part_marker)?;
    let max_parts = parse_max_parts(req.input.max_parts)?;
    let version_id = parse_version_id(req.input.version_id)?;
    let bucket = req.input.bucket.clone();
    let key = req.input.key.clone();
    let bucket_info = req.extensions.get::<BucketInfo>().cloned();
    let group_id = bucket_info
        .as_ref()
        .map(|info| info.group_id)
        .unwrap_or(user_access.group_id);
    // Only the records of this node answer here, so a range kept elsewhere is no missing key.
    let catching_up = adapter
        .read_scope(bucket_info.as_ref(), &key, false)
        .await?;
    forward::refuse_behind(catching_up, version_id.is_some(), bucket_info.as_ref())?;

    let result = drive(
        GetAttributesOperation::new(GetAttributesInput {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id,
            include_parts: requested.object_parts,
        }),
        &adapter.state,
    )
    .await
    .map_err(|error| {
        forward::catch_up_miss(error.into_s3_error(), catching_up, bucket_info.as_ref())
    })?;

    // A link answers from its recorded target only to a caller who may read the target.
    if let Some(binding) = result.source_binding.as_ref() {
        let admitted = req.extensions.get::<AuthContext>();
        adapter
            .check_link((&user_access, admitted), &bucket, binding)
            .await?;
    }
    // A reference answers from its source observation without opening a source read.
    let remote_info = if result.location.is_none() && result.source_metadata.is_none() {
        Some(
            drive(
                ObjectInfoOperation::new(
                    aruna_ops_data::s3::object::get::GetObjectInput {
                        bucket,
                        key,
                        version_id,
                        range: None,
                        group_id,
                        user_identity: user_access.user_identity,
                        realm_id: adapter.realm_id,
                        node_id: adapter.node_id,
                    },
                    user_access.path_restrictions.clone(),
                ),
                &adapter.state,
            )
            .await
            .map_err(IntoS3Error::into_s3_error)?,
        )
    } else {
        None
    };

    let response_fields = adapter.build_response_fields(
        result.location.as_ref(),
        remote_info.as_ref(),
        None,
        result.source_metadata.as_ref(),
        None,
        result.version_created_at,
    );

    let checksum = requested
        .checksum
        .then(|| attributes_checksum(remote_info.as_ref(), &result))
        .flatten();

    let object_parts = requested
        .object_parts
        .then(|| {
            attributes_parts(
                &result,
                requested_part_marker,
                part_number_marker,
                max_parts,
            )
        })
        .flatten();

    Ok(S3Response::new(attributes_output(
        requested,
        response_fields,
        &result,
        checksum,
        object_parts,
    )))
}

#[tracing::instrument(err, skip(adapter, req))]
pub(super) async fn head_object(
    adapter: &ArunaS3Service,
    req: S3Request<HeadObjectInput>,
) -> S3Result<S3Response<HeadObjectOutput>> {
    if let Some(view) = req.extensions.get::<InputView>().copied() {
        return adapter.view_head(view, req.input).await;
    }
    debug!(
        bucket = %req.input.bucket,
        key = %req.input.key,
        "Received HEAD Request"
    );

    let user_access = req.extensions.get::<UserAccess>().cloned().ok_or_else(|| {
        error!(error = "Missing user context");
        s3_error!(UnexpectedContent, "Missing user context")
    })?;
    reject_sse(
        req.input.sse_customer_algorithm.is_some()
            || req.input.sse_customer_key.is_some()
            || req.input.sse_customer_key_md5.is_some(),
    )?;
    let conditions = ReadConditions::from(&req.input);
    let version_id = parse_version_id(req.input.version_id)?;
    let requested_range = req.input.range;
    let part_number = requested_part(req.input.part_number, requested_range.is_some())?;
    let bucket = req.input.bucket.clone();
    let key = req.input.key.clone();
    let bucket_info = req.extensions.get::<BucketInfo>().cloned();
    let group_id = bucket_info
        .as_ref()
        .map(|info| info.group_id)
        .unwrap_or(user_access.group_id);
    let member_key = forward::reads::member_key(
        true,
        (&bucket, &key, version_id),
        req.uri.query(),
        &req.headers,
    );
    let answer = adapter
        .member_read(
            &req.extensions,
            &user_access,
            bucket_info.as_ref(),
            member_key.clone(),
        )
        .await?;
    let stale = match answer {
        MemberRead::Remote { body, stale } => {
            let mut response = forward::reads::forwarded_head(&body);
            forward::reads::mark_stale(&mut response.headers, stale.as_slice());
            return Ok(response);
        }
        MemberRead::Local(stale) => stale,
    };
    let catching_up = adapter
        .read_scope(bucket_info.as_ref(), &key, false)
        .await?;
    let operation = HeadObjectOperation::new(aruna_ops_data::s3::object::head::HeadObjectInput {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id,
    })
    .with_records();

    let result = match drive(operation, &adapter.state).await {
        Ok(result) => result,
        Err(error) => {
            let error = error.into_s3_error();
            if let Some(range_id) = stale {
                return Err(forward::reads::stale_error(error, range_id));
            }
            let caller = (&user_access, bucket_info.as_ref());
            let miss = adapter.missed_read(&req.extensions, caller, member_key, &error);
            return match miss.await? {
                MemberRead::Remote { body, .. } => Ok(forward::reads::forwarded_head(&body)),
                // While the coordinator cannot answer, this copy's miss stands, marked.
                MemberRead::Local(Some(range_id)) => {
                    Err(forward::reads::stale_error(error, range_id))
                }
                MemberRead::Local(None) => Err(forward::catch_up_miss(
                    error,
                    catching_up,
                    bucket_info.as_ref(),
                )),
            };
        }
    };

    // A record without bytes names no ETag, so the coordinator answers while it is reachable.
    if stale.is_none() && (result.source_binding.as_ref()).is_some_and(record_only) {
        let caller = (&user_access, bucket_info.as_ref());
        let error = s3_error!(NoSuchVersion);
        let read = adapter.missed_read(&req.extensions, caller, member_key, &error);
        if let MemberRead::Remote { body, .. } = read.await? {
            return Ok(forward::reads::forwarded_head(&body));
        }
        // A member that wants the coordinator's answer goes on to it after a miss here.
        let binding = bucket_info
            .as_ref()
            .and_then(|info| info.distribution.as_ref());
        let delegated = req.extensions.get::<DelegatedRequest>();
        if delegated.is_some_and(|asked| !asked.copy_read)
            && let Some(binding) = binding
            && let Ok(Some(_)) = drive(read_coordinator(binding, &key), &adapter.state).await
        {
            return Err(error);
        }
    }

    // A link answers from its recorded target only to a caller who may read the target.
    if let Some(binding) = result.source_binding.as_ref() {
        let admitted = req.extensions.get::<AuthContext>();
        adapter
            .check_link((&user_access, admitted), &bucket, binding)
            .await?;
    }
    // A reference answers from its source observation without opening a source read.
    let remote_info = if result.location.is_none() && result.source_metadata.is_none() {
        Some(
            drive(
                ObjectInfoOperation::new(
                    aruna_ops_data::s3::object::get::GetObjectInput {
                        bucket: bucket.clone(),
                        key: key.clone(),
                        version_id,
                        range: None,
                        group_id,
                        user_identity: user_access.user_identity,
                        realm_id: adapter.realm_id,
                        node_id: adapter.node_id,
                    },
                    user_access.path_restrictions.clone(),
                ),
                &adapter.state,
            )
            .await
            .map_err(IntoS3Error::into_s3_error)?,
        )
    } else {
        None
    };

    let response_fields = adapter.build_response_fields(
        result.location.as_ref(),
        remote_info.as_ref(),
        Some(&result.metadata),
        result.source_metadata.as_ref(),
        result.last_refresh,
        result.version_created_at,
    );
    let held = |condition: &ObjectIfMatch| result.matches_if_match(condition, remote_info.as_ref());
    let modified = response_fields.last_modified.as_ref();
    conditions.check(held, response_fields.e_tag.as_ref(), modified)?;
    // A ranged or part HEAD describes exactly the bytes the same GET answers with.
    let part = match part_number {
        Some(number) => {
            let version = result.resolved_version_id.or(version_id);
            let selected = adapter.select_part(&bucket, &key, version, number);
            Some(selected.await?.1)
        }
        None => None,
    };
    let full_length = (response_fields.content_length)
        .and_then(|length| u64::try_from(length).ok())
        .unwrap_or(0);
    let slice = read_range(part.as_ref(), requested_range)
        .map(|range| range.resolve(full_length))
        .transpose()
        .map_err(|_| s3_error!(InvalidRange, "The requested range is not satisfiable"))?;
    let mut output = HeadObjectOutput {
        server_side_encryption: location_sse(result.location.as_ref()),
        accept_ranges: slice.as_ref().map(|_| "bytes".to_string()),
        content_length: (slice.as_ref())
            .map(|slice| slice.content_length)
            .or(response_fields.content_length),
        content_range: slice.as_ref().map(|slice| slice.content_range.clone()),
        content_type: response_fields.content_type,
        e_tag: response_fields.e_tag,
        version_id: result.version_id.map(|version_id| version_id.to_string()),
        last_modified: response_fields.last_modified,
        metadata: response_fields.metadata,
        parts_count: parts_count(part.as_ref()),
        ..Default::default()
    };

    output.apply_kept(response_fields.kept);
    // As on GET, a partial answer carries no full-object checksum.
    let checksums = slice.is_none() && checksum_mode_enabled(&req.headers);
    if checksums && let Some(info) = remote_info.as_ref() {
        output.apply_checksums(encode_checksums(
            checksum_response_hashes(info.checksum_type, &info.hashes, &info.composite_hashes),
            ChecksumSelection::AllStored,
            map_checksum_type(info.checksum_type),
            info.part_count,
        ));
    } else if checksums && let Some(location) = result.location.as_ref() {
        output.apply_checksums(encode_checksums(
            checksum_response_hashes(
                result.checksum_type,
                &location.hashes,
                &result.composite_hashes,
            ),
            ChecksumSelection::AllStored,
            map_checksum_type(result.checksum_type),
            result.part_count,
        ));
    }

    // The S3 server answers a HEAD with a Content-Range as 206.
    let mut response = S3Response::new(output);
    forward::reads::mark_stale(&mut response.headers, stale.as_slice());
    Ok(response)
}

/// The conditional headers of one GET or HEAD, decided in RFC 9110 section 13.2.2 order
/// before any body, range or part is served.
#[derive(Clone, Debug, Default)]
pub(super) struct ReadConditions {
    pub(super) if_match: Option<ETagCondition>,
    pub(super) if_none_match: Option<ETagCondition>,
    pub(super) if_modified_since: Option<Timestamp>,
    pub(super) if_unmodified_since: Option<Timestamp>,
}

impl ReadConditions {
    fn of(
        etags: (&Option<ETagCondition>, &Option<ETagCondition>),
        dates: (&Option<Timestamp>, &Option<Timestamp>),
    ) -> Self {
        Self {
            if_match: etags.0.clone(),
            if_none_match: etags.1.clone(),
            if_modified_since: dates.0.clone(),
            if_unmodified_since: dates.1.clone(),
        }
    }
}

impl From<&GetObjectInput> for ReadConditions {
    fn from(input: &GetObjectInput) -> Self {
        let etags = (&input.if_match, &input.if_none_match);
        let dates = (&input.if_modified_since, &input.if_unmodified_since);
        Self::of(etags, dates)
    }
}

impl From<&HeadObjectInput> for ReadConditions {
    fn from(input: &HeadObjectInput) -> Self {
        let etags = (&input.if_match, &input.if_none_match);
        let dates = (&input.if_modified_since, &input.if_unmodified_since);
        Self::of(etags, dates)
    }
}

impl ReadConditions {
    /// `held` answers `If-Match` for the version; `etag` and `modified` are what its answer
    /// carries. A failed precondition answers 412, an unchanged version 304.
    pub(super) fn check(
        &self,
        held: impl FnOnce(&ObjectIfMatch) -> bool,
        etag: Option<&ETag>,
        modified: Option<&Timestamp>,
    ) -> S3Result<()> {
        // Dates compare as the Last-Modified header shows them, in whole seconds.
        let modified = modified.and_then(whole_seconds);
        let matched = (self.if_match.as_ref())
            .map(|condition| held(&super::writes::delete_if_match(condition)));
        match (matched, &self.if_unmodified_since) {
            (Some(false), _) => {
                return Err(s3_error!(PreconditionFailed, "The ETag does not match"));
            }
            (None, Some(since)) if modified.as_ref().is_some_and(|time| time > since) => {
                return Err(s3_error!(
                    PreconditionFailed,
                    "The object was modified after If-Unmodified-Since"
                ));
            }
            _ => {}
        }
        let unchanged = match (&self.if_none_match, &self.if_modified_since) {
            (Some(ETagCondition::Any), _) => true,
            (Some(ETagCondition::ETag(tag)), _) => etag.is_some_and(|etag| etag.weak_cmp(tag)),
            (None, Some(since)) => modified.as_ref().is_some_and(|time| time <= since),
            (None, None) => false,
        };
        match unchanged {
            true => Err(s3_error!(NotModified)),
            false => Ok(()),
        }
    }
}

/// `time` as an HTTP date carries it, in whole seconds.
fn whole_seconds(time: &Timestamp) -> Option<Timestamp> {
    let mut text = Vec::new();
    time.format(TimestampFormat::HttpDate, &mut text).ok()?;
    let text = std::str::from_utf8(&text).ok()?;
    Timestamp::parse(TimestampFormat::HttpDate, text).ok()
}

/// The part a GET or HEAD asks for; S3 refuses it together with a `Range`.
pub(super) fn requested_part(
    part_number: Option<PartNumber>,
    ranged: bool,
) -> S3Result<Option<u16>> {
    match part_number {
        None => Ok(None),
        Some(_) if ranged => Err(s3_error!(
            InvalidRequest,
            "Cannot specify both Range header and partNumber query parameter"
        )),
        Some(number) => parse_part_number(number, S3ErrorCode::InvalidArgument).map(Some),
    }
}

/// The bytes a read answers with: the selected part, otherwise the `Range` header.
fn read_range(
    part: Option<&PartSelection>,
    range: Option<s3s::dto::Range>,
) -> Option<ObjectRangeRequest> {
    match part {
        Some(PartSelection::Part { start, end, .. }) => Some(ObjectRangeRequest::StartEnd {
            start: *start,
            end: *end,
        }),
        _ => range.map(object_range_request),
    }
}

/// The part count S3 reports, only for a part read of a multipart upload.
fn parts_count(part: Option<&PartSelection>) -> Option<i32> {
    match part {
        Some(PartSelection::Part { count, .. }) => i32::try_from(*count).ok(),
        _ => None,
    }
}

impl ArunaS3Service {
    /// The version a part read resolves to and the bytes part `number` covers in it.
    async fn select_part(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<Ulid>,
        number: u16,
    ) -> S3Result<(Option<Ulid>, PartSelection)> {
        let input = GetAttributesInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id,
            include_parts: true,
        };
        let attributes = drive(GetAttributesOperation::new(input), &self.state)
            .await
            .map_err(IntoS3Error::into_s3_error)?;
        let part = (attributes.select_part(number))
            .map_err(|_| s3_error!(InvalidRange, "The requested part does not exist"))?;
        Ok((attributes.resolved_version_id, part))
    }
}

#[cfg(test)]
mod tests {
    use super::super::writes::delete_if_match;
    use super::{PartSelection, ReadConditions, parts_count, read_range, requested_part};
    use crate::s3::service::reference_etag;
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::storage::object_read::ObjectRangeRequest;
    use s3s::S3ErrorCode;
    use s3s::dto::{ETag, ETagCondition, Range, Timestamp};
    use std::collections::BTreeMap;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn conditions_keep_precedence() {
        // If-Match, else If-Unmodified-Since; then If-None-Match, else If-Modified-Since.
        // Dates count in the whole seconds the Last-Modified header shows.
        let etag = ETag::Strong("abc".to_string());
        let at = |millis| Timestamp::from(UNIX_EPOCH + Duration::from_millis(millis));
        let modified = at(100_500);
        let outcome = |conditions: ReadConditions, held: bool| {
            let checked = conditions.check(|_| held, Some(&etag), Some(&modified));
            checked.err().map(|error| error.code().clone())
        };
        let tag = |value: &str| Some(ETagCondition::ETag(ETag::Strong(value.to_string())));
        let (failed, unchanged) = (
            Some(S3ErrorCode::PreconditionFailed),
            Some(S3ErrorCode::NotModified),
        );
        let none = ReadConditions::default();
        assert_eq!(outcome(none.clone(), true), None);

        let mismatch = ReadConditions {
            if_match: tag("other"),
            ..none.clone()
        };
        assert_eq!(outcome(mismatch, false), failed);
        let earlier = ReadConditions {
            if_unmodified_since: Some(at(99_000)),
            ..none.clone()
        };
        assert_eq!(outcome(earlier.clone(), true), failed);
        let same_second = ReadConditions {
            if_unmodified_since: Some(at(100_000)),
            ..none.clone()
        };
        assert_eq!(outcome(same_second, true), None);
        let held = ReadConditions {
            if_match: Some(ETagCondition::Any),
            ..earlier
        };
        assert_eq!(outcome(held, true), None);

        let weak = ETagCondition::ETag(ETag::Weak("abc".to_string()));
        for matching in [weak, ETagCondition::Any] {
            let conditions = ReadConditions {
                if_none_match: Some(matching),
                ..none.clone()
            };
            assert_eq!(outcome(conditions, true), unchanged);
        }
        let since = ReadConditions {
            if_modified_since: Some(at(100_000)),
            ..none.clone()
        };
        assert_eq!(outcome(since.clone(), true), unchanged);
        let before = ReadConditions {
            if_modified_since: Some(at(99_000)),
            ..none.clone()
        };
        assert_eq!(outcome(before, true), None);
        let other = ReadConditions {
            if_none_match: tag("other"),
            ..since
        };
        assert_eq!(outcome(other, true), None);

        let both = ReadConditions {
            if_match: tag("other"),
            if_none_match: Some(ETagCondition::Any),
            ..none
        };
        assert_eq!(outcome(both, false), failed);
    }

    #[test]
    fn part_request_checked() {
        // A part number lies in 1..=10000, as S3 numbers parts, and excludes a Range.
        assert_eq!(requested_part(None, true).unwrap(), None);
        assert_eq!(requested_part(Some(2), false).unwrap(), Some(2));
        let both = requested_part(Some(1), true).unwrap_err();
        assert_eq!(both.code(), &S3ErrorCode::InvalidRequest);
        for number in [0, -1, 10_001] {
            let invalid = requested_part(Some(number), false).unwrap_err();
            assert_eq!(invalid.code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn part_bounds_range() {
        // A multipart part replaces the Range with its own bounds and reports the part count.
        let part = PartSelection::Part {
            start: 10,
            end: 13,
            count: 2,
        };
        let bounds = ObjectRangeRequest::StartEnd { start: 10, end: 13 };
        assert_eq!(read_range(Some(&part), None), Some(bounds.clone()));
        assert_eq!(parts_count(Some(&part)), Some(2));
        let slice = bounds.resolve(14).unwrap();
        assert_eq!(slice.content_range, "bytes 10-13/14");
        assert_eq!(slice.content_length, 4);
        // Part 1 of a simple object is all of it.
        assert_eq!(read_range(Some(&PartSelection::Whole), None), None);
        assert_eq!(parts_count(Some(&PartSelection::Whole)), None);
        let ranged = read_range(
            None,
            Some(Range::Int {
                first: 2,
                last: None,
            }),
        );
        assert_eq!(ranged, Some(ObjectRangeRequest::Start { start: 2 }));
        let beyond = read_range(
            None,
            Some(Range::Int {
                first: 14,
                last: None,
            }),
        );
        assert!(beyond.unwrap().resolve(14).is_err());
    }

    #[test]
    fn weak_reference_fails() {
        let meta = SourceMetadata {
            content_length: 10,
            content_type: Some("text/plain".to_string()),
            etag: None,
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let tag = reference_etag(&meta);
        assert!(matches!(tag, ETag::Weak(_)));
        let raw = tag.value().to_string();
        let weak_formatted = format!("W/\"{raw}\"");
        assert!(
            !delete_if_match(&ETagCondition::ETag(ETag::Strong(raw.clone())))
                .matches(Some(&weak_formatted))
        );
        assert!(
            !delete_if_match(&ETagCondition::ETag(ETag::Weak(raw))).matches(Some(&weak_formatted))
        );
        assert!(delete_if_match(&ETagCondition::Any).matches(Some(&weak_formatted)));
        assert!(
            delete_if_match(&ETagCondition::ETag(ETag::Strong("abc".to_string())))
                .matches(Some("\"abc\""))
        );
    }
}
