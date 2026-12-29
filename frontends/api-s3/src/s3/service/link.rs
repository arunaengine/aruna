//! Follows links in S3 reads: a link answers only to a caller who may read its target, and its
//! bytes come from the target's exact version under that caller's own rights.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::local::credential_job_id;
use aruna_core::structs::execution::staging::VersionSourceBinding;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::WritePrecondition;
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::structs::storage::listing::{ListVersionsItem, ListVersionsResult};
use aruna_core::structs::storage::read_grant::READ_OPERATION;
use aruna_ops_data::s3::object::get::LinkedVersion;
use aruna_ops_data::s3::object::link::{
    AuthorizeTargetOperation, CreateLinkOperation, HeadTargetOperation, LinkCaller, LinkError,
    LinkNode, LinkSource, ReadTargetOperation, TargetVisibleOperation,
};
use aruna_ops_data::s3::object::versions::{ListVersionsInput, ListVersionsOperation};
use aruna_ops_data::s3::object::visible::SCAN_BUDGET;
use aruna_ops_data::transfer::copy::{CopySourceConditions, evaluate_source_conditions};
use aruna_runner::driver::drive;
use aruna_runner::position::seal_cursor;
use s3s::dto::{ETag, ETagCondition, GetObjectOutput, StreamingBlob};
use s3s::{S3Response, S3Result, s3_error};
use std::collections::HashMap;

use super::ArunaS3Service;
use super::object::object_range_request;
use super::reads::ReadConditions;
use super::response::{ApplyKept, ObjectResponseFields};
use crate::s3::error::{IntoS3Error, bucket_locked_error};

pub(in crate::s3::service) fn link_error(error: LinkError) -> s3s::S3Error {
    match error {
        LinkError::Denied => s3_error!(AccessDenied, "The link target may not be read"),
        LinkError::NotFound => s3_error!(NoSuchKey, "The link target does not exist."),
        LinkError::Locked => bucket_locked_error(),
        LinkError::PreconditionFailed => {
            s3_error!(PreconditionFailed, "The ETag does not match")
        }
        LinkError::Unavailable(_) => {
            s3_error!(ServiceUnavailable, "The link target is unavailable")
        }
        LinkError::Invalid(reason) => s3_error!(InvalidArgument, "{reason}"),
    }
}

impl ArunaS3Service {
    /// The caller a link is followed for, as the request was admitted when it is known. A run's
    /// own credential reads the links of its own workspace as the run's creator.
    async fn link_caller(
        &self,
        access: &UserAccess,
        bucket: &str,
        admitted: Option<&AuthContext>,
    ) -> LinkCaller {
        let mut auth = admitted.cloned().unwrap_or_else(|| AuthContext {
            user_id: access.user_identity,
            realm_id: self.realm_id,
            path_restrictions: access.path_restrictions.clone(),
            session: access.session.clone(),
        });
        if let Some(job_id) = credential_job_id(&access.access_key)
            && let Ok(Some(record)) = crate::job_service::read_job_record(&self.state, job_id).await
            && record.created_by == access.user_identity
            && record.workspace_bucket.as_deref() == Some(bucket)
        {
            auth.path_restrictions = None;
        }
        LinkCaller::of_access(auth, access)
    }

    /// This node as a link read needs it.
    pub(in crate::s3::service) fn link_node(&self) -> LinkNode {
        LinkNode {
            local: self.node_id,
            ids: self.state.node_and_realm(),
        }
    }

    /// Refuses a link the caller may not read the target of; other versions pass.
    pub(super) async fn check_link(
        &self,
        (access, admitted): (&UserAccess, Option<&AuthContext>),
        bucket: &str,
        binding: &VersionSourceBinding,
    ) -> S3Result<()> {
        let Some(target) = LinkTarget::of(binding, self.realm_id) else {
            return Ok(());
        };
        let caller = self.link_caller(access, bucket, admitted).await;
        drive(
            HeadTargetOperation::new(&caller, &target, self.link_node()),
            &self.state,
        )
        .await
        .map_err(link_error)
    }

    /// The headers of a link, as HEAD and the listings show it: what is set on the link itself wins
    /// over what its target recorded, and the date is that of the target.
    pub(super) fn link_fields(&self, linked: &LinkedVersion) -> ObjectResponseFields {
        let (metadata, refreshed) = (Some(&linked.metadata), Some(linked.last_refresh));
        let recorded = Some(&linked.recorded);
        self.build_response_fields(None, None, metadata, recorded, refreshed, None)
    }

    /// A GetObject of a link: the target's bytes, or the asked range of them. `If-Match` holds
    /// against the recorded target, so a read after a relink fails instead of mixing targets.
    pub(super) async fn follow_get(
        &self,
        (access, admitted): (&UserAccess, Option<&AuthContext>),
        bucket: &str,
        linked: &LinkedVersion,
        (range, conditions): (Option<s3s::dto::Range>, ReadConditions),
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let recorded = &linked.recorded;
        let target = LinkTarget::of(&linked.source, self.realm_id)
            .ok_or_else(|| s3_error!(InternalError, "The link record is malformed"))?;
        let caller = self.link_caller(access, bucket, admitted).await;
        let conditional = matches!(conditions.if_match, Some(ETagCondition::ETag(_)));
        let held = conditions.if_match.as_ref().is_none_or(|condition| {
            super::writes::delete_if_match(condition).matches(recorded.etag.as_deref())
        });
        if !held {
            // Only a caller the target's GET admits learns that its ETag differs, before any
            // range is weighed: here the local check decides; elsewhere the target opens a read.
            match target.arn.node_id == self.node_id {
                true => {
                    let check = AuthorizeTargetOperation::new(
                        &caller.auth,
                        &target,
                        caller.extras(READ_OPERATION),
                    );
                    drive(check, &self.state).await
                }
                false => {
                    let node = self.link_node();
                    let read = ReadTargetOperation::new(&caller, &target, node, None);
                    drive(read, &self.state).await.map(drop)
                }
            }
            .map_err(link_error)?;
            return Err(s3_error!(PreconditionFailed, "The ETag does not match"));
        }
        let resolved = range
            .map(object_range_request)
            .map(|range| range.resolve(recorded.content_length))
            .transpose()
            .map_err(|_| s3_error!(InvalidRange, "The requested range is not satisfiable"))?;
        let asked = resolved.as_ref().map(|resolved| resolved.range.clone());
        let read = ReadTargetOperation::new(&caller, &target, self.link_node(), asked)
            .require_bound(conditional);
        let blob = drive(read, &self.state).await.map_err(link_error)?;
        let e_tag =
            (recorded.etag.as_ref()).map(|etag| ETag::Strong(etag.trim_matches('"').to_string()));
        let fields = self.link_fields(linked);
        // If-Match held above; the other validators decide once the target admitted the read.
        conditions.check(|_| true, e_tag.as_ref(), fields.last_modified.as_ref())?;
        let length = match &resolved {
            Some(resolved) => resolved.content_length,
            None => i64::try_from(recorded.content_length).unwrap_or(i64::MAX),
        };
        let mut output = GetObjectOutput {
            body: Some(StreamingBlob::wrap(blob)),
            accept_ranges: Some("bytes".to_string()),
            content_length: Some(length),
            content_range: resolved
                .as_ref()
                .map(|resolved| resolved.content_range.clone()),
            content_type: fields.content_type,
            e_tag,
            version_id: Some(linked.version_id.to_string()),
            last_modified: fields.last_modified,
            metadata: fields.metadata,
            ..Default::default()
        };
        output.apply_kept(fields.kept);
        Ok(match resolved.is_some() {
            true => S3Response::with_status(output, http::StatusCode::PARTIAL_CONTENT),
            false => S3Response::new(output),
        })
    }
}

impl ArunaS3Service {
    /// What a copy of `linked` reads, once its caller passed the check a GET of the link makes: a
    /// file on this node. The conditions hold against what the link recorded, as its HEAD shows.
    pub(super) async fn copy_target(
        &self,
        (access, auth): (&UserAccess, &AuthContext),
        bucket: &str,
        linked: &LinkedVersion,
        conditions: &CopySourceConditions,
    ) -> S3Result<(LinkTarget, AuthContext)> {
        let target = LinkTarget::of(&linked.source, self.realm_id)
            .ok_or_else(|| s3_error!(InternalError, "The link record is malformed"))?;
        // A read from another node names neither its placement rules nor its encryption.
        if target.arn.node_id != self.node_id || !linked.source_policies.is_empty() {
            return Err(s3_error!(
                NotImplemented,
                "This copy does not follow the link"
            ));
        }
        let caller = self.link_caller(access, bucket, Some(auth)).await;
        let extras = caller.extras(READ_OPERATION);
        let check = AuthorizeTargetOperation::new(&caller.auth, &target, extras);
        drive(check, &self.state).await.map_err(link_error)?;
        let etag = linked.recorded.etag.as_deref();
        let modified = (linked.recorded.last_modified).or(Some(linked.last_refresh));
        evaluate_source_conditions(conditions, etag, modified, true)
            .map_err(IntoS3Error::into_s3_error)?;
        Ok((target, caller.auth))
    }

    /// CopyObject with the link mode: a link at the destination to the source's exact version,
    /// on this node or on the node `x-aruna-copy-source-node` names.
    pub(super) async fn copy_link(
        &self,
        req: &s3s::S3Request<s3s::dto::CopyObjectInput>,
        access: &UserAccess,
        dest: Option<&aruna_core::structs::storage::blob::BucketInfo>,
        (bucket, key, version): (String, String, Option<ulid::Ulid>),
        (condition, metadata): (WritePrecondition, Option<HashMap<String, String>>),
    ) -> S3Result<S3Response<s3s::dto::CopyObjectOutput>> {
        let dest =
            dest.ok_or_else(|| s3_error!(NoSuchBucket, "The specified bucket does not exist."))?;
        if dest.distribution.is_some() {
            return Err(s3_error!(
                NotImplemented,
                "Links in a distributed bucket are not supported"
            ));
        }
        let header = aruna_core::structs::storage::link::SOURCE_NODE_HEADER;
        let node_id = match req.headers.get(header) {
            Some(value) => value
                .to_str()
                .ok()
                .and_then(|value| std::str::FromStr::from_str(value.trim()).ok())
                .ok_or_else(|| {
                    s3_error!(InvalidArgument, "The copy source node is not a node id")
                })?,
            None => self.node_id,
        };
        let caller = self.link_caller(access, &req.input.bucket, None).await;
        let source = LinkSource {
            node_id,
            bucket,
            key,
            version,
        };
        let destination = (
            req.input.bucket.as_str(),
            req.input.key.as_str(),
            dest.group_id,
        );
        let create = CreateLinkOperation::new(&caller, destination, self.link_node(), source)
            .with_condition(condition)
            .with_metadata(metadata);
        let version = drive(create, &self.state).await.map_err(link_error)?;
        Ok(S3Response::new(s3s::dto::CopyObjectOutput {
            copy_object_result: Some(s3s::dto::CopyObjectResult {
                e_tag: Some(ETag::Strong(version.to_string())),
                ..Default::default()
            }),
            version_id: Some(version.to_string()),
            ..Default::default()
        }))
    }
}

impl ArunaS3Service {
    /// Whom a listing follows links for. A request without a credential reads as the Everyone
    /// principal, and as no credential expires, only the delegation's lifetime bounds a HEAD.
    pub(in crate::s3::service) async fn listing_caller(
        &self,
        reader: Option<&UserAccess>,
        bucket: &str,
    ) -> LinkCaller {
        match reader {
            Some(access) => self.link_caller(access, bucket, None).await,
            None => LinkCaller {
                auth: AuthContext::anonymous(self.realm_id),
                credential: (String::new(), ulid::Ulid::nil(), u64::MAX),
                session_narrows: false,
            },
        }
    }
}

impl ArunaS3Service {
    /// Whether a listed version may show: every one but a link the reader may not follow.
    async fn version_shows(&self, caller: &LinkCaller, item: &ListVersionsItem) -> S3Result<bool> {
        let ListVersionsItem::Version {
            link: Some(binding),
            ..
        } = item
        else {
            return Ok(true);
        };
        match LinkTarget::of(binding, self.realm_id) {
            Some(target) => {
                let visible = TargetVisibleOperation::new(caller, &target, self.link_node());
                drive(visible, &self.state).await.map_err(link_error)
            }
            None => Ok(false),
        }
    }

    async fn list_versions(&self, input: &ListVersionsInput) -> S3Result<ListVersionsResult> {
        drive(ListVersionsOperation::new(input.clone()), &self.state)
            .await
            .map_err(IntoS3Error::into_s3_error)
    }

    /// Seeks one shown version below `group` from `at`, spending the budget on hidden ones.
    async fn probe_versions(
        &self,
        (caller, input): (&LinkCaller, &ListVersionsInput),
        (group, at): (&str, (Option<String>, Option<ulid::Ulid>)),
        budget: &mut usize,
    ) -> S3Result<VersionProbe> {
        // The first page holds one version, as the first one of a prefix usually shows.
        let mut probe = ListVersionsInput {
            prefix: Some(group.to_string()),
            delimiter: None,
            key_marker: at.0,
            version_id_marker: at.1,
            max_keys: Some(1),
            ..input.clone()
        };
        loop {
            let page = self.list_versions(&probe).await?;
            for item in &page.items {
                if self.version_shows(caller, item).await? {
                    return Ok(VersionProbe::Shown);
                }
                *budget = budget.saturating_sub(1);
                if *budget == 0 {
                    let (key, version) = item_marker(item);
                    return Ok(VersionProbe::Stopped(VersionCursor {
                        pending: Some((group.to_string(), Some(key), version)),
                        ..Default::default()
                    }));
                }
            }
            if !page.is_truncated {
                return Ok(VersionProbe::Empty);
            }
            (probe.key_marker, probe.version_id_marker) =
                (page.next_key_marker, page.next_version_marker);
            probe.max_keys = None;
        }
    }

    /// One version page the reader may see, from `input`'s markers or a sealed `hidden` cursor.
    /// A link version shows only with its target and a prefix once a version below it does; the
    /// markers name only shown entries, or are sealed when the page stopped among hidden ones.
    pub(super) async fn visible_versions(
        &self,
        access: &UserAccess,
        mut input: ListVersionsInput,
        hidden: Option<VersionCursor>,
    ) -> S3Result<ListVersionsResult> {
        let caller = self.link_caller(access, &input.bucket, None).await;
        let max = input
            .max_keys
            .unwrap_or(ListVersionsOperation::DEFAULT_MAX_KEYS);
        let mut shown = ListVersionsResult {
            items: Vec::new(),
            common_prefixes: Vec::new(),
            is_truncated: false,
            next_key_marker: None,
            next_version_marker: None,
        };
        let mut budget = SCAN_BUDGET;
        let mut last: Option<(String, Option<ulid::Ulid>)> = None;
        let seal = |shown: &mut ListVersionsResult, cursor: &VersionCursor| -> S3Result<()> {
            let sealed = seal_cursor(cursor)
                .ok_or_else(|| s3_error!(InternalError, "The listing cursor was not sealed"))?;
            (shown.is_truncated, shown.next_key_marker) = (true, Some(sealed));
            Ok(())
        };
        let after = |shown: &mut ListVersionsResult, last: &(String, Option<ulid::Ulid>)| {
            shown.is_truncated = true;
            (shown.next_key_marker, shown.next_version_marker) = (Some(last.0.clone()), last.1);
        };
        if max == 0 {
            return Ok(shown);
        }
        if let Some(hidden) = hidden {
            (input.key_marker, input.version_id_marker) =
                (hidden.key_marker, hidden.version_marker);
            if let Some((group, key, version)) = hidden.pending {
                let at = (key, version);
                match self
                    .probe_versions((&caller, &input), (&group, at), &mut budget)
                    .await?
                {
                    VersionProbe::Shown => {
                        shown.common_prefixes.push(group.clone());
                        last = Some((group.clone(), None));
                        // A page the prefix fills ends here, and the next one starts past it.
                        if shown.common_prefixes.len() >= max {
                            after(&mut shown, &(group, None));
                            return Ok(shown);
                        }
                    }
                    VersionProbe::Empty => {}
                    VersionProbe::Stopped(stopped) => {
                        let cursor = VersionCursor {
                            key_marker: input.key_marker.clone(),
                            version_marker: input.version_id_marker,
                            ..stopped
                        };
                        seal(&mut shown, &cursor)?;
                        return Ok(shown);
                    }
                }
                (input.key_marker, input.version_id_marker) = (Some(group), None);
            }
        }
        loop {
            let page = self.list_versions(&input).await?;
            let mut entries: Vec<(String, Option<ListVersionsItem>)> = (page.items.into_iter())
                .map(|item| (item_marker(&item).0, Some(item)))
                .chain(page.common_prefixes.into_iter().map(|group| (group, None)))
                .collect();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            let count = entries.len();
            for (index, (name, item)) in entries.into_iter().enumerate() {
                let position = match &item {
                    Some(item) => item_marker(item),
                    None => (name.clone(), None),
                };
                // A hidden version costs one; a prefix pays for the hidden ones its probe met.
                let (visible, cost) = match item {
                    Some(item) => match self.version_shows(&caller, &item).await? {
                        true => {
                            shown.items.push(item);
                            (true, 0)
                        }
                        false => (false, 1),
                    },
                    None => {
                        let at = (None, None);
                        match self
                            .probe_versions((&caller, &input), (&name, at), &mut budget)
                            .await?
                        {
                            VersionProbe::Shown => {
                                shown.common_prefixes.push(name.clone());
                                (true, 0)
                            }
                            VersionProbe::Empty => (false, 0),
                            VersionProbe::Stopped(stopped) => {
                                match &last {
                                    Some(last) => after(&mut shown, last),
                                    None => seal(
                                        &mut shown,
                                        &VersionCursor {
                                            key_marker: input.key_marker.clone(),
                                            version_marker: input.version_id_marker,
                                            ..stopped
                                        },
                                    )?,
                                }
                                return Ok(shown);
                            }
                        }
                    }
                };
                budget = budget.saturating_sub(cost);
                if visible {
                    last = Some(position.clone());
                }
                let rest = index + 1 < count || page.is_truncated;
                let full = shown.items.len() + shown.common_prefixes.len() >= max;
                if (full || budget == 0) && rest {
                    match &last {
                        Some(last) => after(&mut shown, last),
                        None => {
                            let cursor = VersionCursor {
                                key_marker: Some(position.0),
                                version_marker: position.1,
                                pending: None,
                            };
                            seal(&mut shown, &cursor)?;
                        }
                    }
                    return Ok(shown);
                }
                if !visible {
                    (input.key_marker, input.version_id_marker) = (Some(position.0), position.1);
                }
            }
            match (page.is_truncated, &last) {
                (false, _) => return Ok(shown),
                (true, Some(last)) => {
                    after(&mut shown, last);
                    return Ok(shown);
                }
                (true, None) => {
                    (input.key_marker, input.version_id_marker) =
                        (page.next_key_marker, page.next_version_marker);
                }
            }
        }
    }
}

/// Where a version listing stands among hidden versions: its markers, and a common prefix whose
/// shown version is still sought, with that search's own markers.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct VersionCursor {
    pub(super) key_marker: Option<String>,
    pub(super) version_marker: Option<ulid::Ulid>,
    pub(super) pending: Option<(String, Option<String>, Option<ulid::Ulid>)>,
}

enum VersionProbe {
    Shown,
    Empty,
    Stopped(VersionCursor),
}

/// The key an item sorts by and the markers that resume after it.
fn item_marker(item: &ListVersionsItem) -> (String, Option<ulid::Ulid>) {
    match item {
        ListVersionsItem::Version {
            key, version_id, ..
        }
        | ListVersionsItem::DeleteMarker {
            key, version_id, ..
        } => (key.clone(), Some(*version_id)),
    }
}
