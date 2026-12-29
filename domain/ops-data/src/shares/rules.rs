//! Rules for share links: what a new link may name, and how a visit acts for the link's
//! creator narrowed to the link's scope and mode.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::runtimes::SCRIPTS_FOLDER;
use aruna_core::id::NodeId;
use aruna_core::permission_path::escape_permission_path;
use aruna_core::structs::identity::auth::{
    AuthContext, PathRestriction, Permission, SessionKind, SessionRef,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, bucket_permission_path};
use aruna_core::structs::storage::share::{ShareLink, ShareMode, ShareTarget, VISIT_SECS};
use aruna_core::types::GroupId;
use thiserror::Error;

/// Bytes of a label; it names the link in the owner's list only.
pub const MAX_LABEL: usize = 256;

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ShareRuleError {
    #[error("a folder prefix is a relative path that ends with `/`")]
    Prefix,
    #[error("the object key or file name is not a valid relative path")]
    Key,
    #[error("upload links need a bucket or folder")]
    UploadTarget,
    #[error("the expiry must lie in the future")]
    Expiry,
    #[error("the label is longer than {MAX_LABEL} bytes")]
    Label,
}

/// Checks a new or changed link at `now` (Unix seconds).
pub fn validate_link(link: &ShareLink, now: u64) -> Result<(), ShareRuleError> {
    if link.label.len() > MAX_LABEL {
        return Err(ShareRuleError::Label);
    }
    if link.expires_at.is_some_and(|expiry| expiry <= now) {
        return Err(ShareRuleError::Expiry);
    }
    match &link.target {
        ShareTarget::Folder { prefix, .. } => {
            let folder = prefix.strip_suffix('/').ok_or(ShareRuleError::Prefix)?;
            relative_path(folder).map_err(|_| ShareRuleError::Prefix)?;
        }
        ShareTarget::Object { key, .. } => relative_path(key)?,
        ShareTarget::Bucket { .. } | ShareTarget::Dataset { .. } => {}
    }
    let uploads_allowed = matches!(
        link.target,
        ShareTarget::Bucket { .. } | ShareTarget::Folder { .. }
    );
    if link.mode.uploads() && !uploads_allowed {
        return Err(ShareRuleError::UploadTarget);
    }
    Ok(())
}

/// The permission the creator needs on the target: WRITE for links that upload.
pub fn required_permission(mode: ShareMode) -> Permission {
    match mode.uploads() {
        true => Permission::WRITE,
        false => Permission::READ,
    }
}

/// The node paths a visit's restriction covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeScope {
    /// This node only, for an ordinary bucket.
    Node(NodeId),
    /// Every member of a distributed bucket; each checks the visit on its own node path.
    Members,
}

impl NodeScope {
    /// The scope of `info` as this node `node_id` holds it.
    pub fn of(info: &BucketInfo, node_id: NodeId) -> Self {
        match info.distribution {
            Some(_) => Self::Members,
            None => Self::Node(node_id),
        }
    }
}

/// The pattern of `bucket`'s permission path in `nodes`, without a trailing `/`.
pub fn bucket_pattern(
    realm_id: RealmId,
    group_id: GroupId,
    nodes: NodeScope,
    bucket: &str,
) -> String {
    match nodes {
        NodeScope::Node(node_id) => {
            escape_permission_path(&bucket_permission_path(realm_id, group_id, node_id, bucket))
        }
        NodeScope::Members => format!(
            "{}/*/{}",
            escape_permission_path(&format!("/{realm_id}/g/{group_id}/data")),
            escape_permission_path(bucket)
        ),
    }
}

/// The path pattern a bucket, folder or object visit is confined to; `None` for a dataset,
/// whose files are confined one object at a time.
pub fn scope_pattern(link: &ShareLink, realm_id: RealmId, nodes: NodeScope) -> Option<String> {
    let bucket_path = |bucket: &str| bucket_pattern(realm_id, link.group_id, nodes, bucket);
    match &link.target {
        ShareTarget::Bucket { bucket } => Some(format!("{}/**", bucket_path(bucket))),
        ShareTarget::Folder { bucket, prefix } => Some(format!(
            "{}/{}**",
            bucket_path(bucket),
            escape_permission_path(prefix)
        )),
        ShareTarget::Object { bucket, key } => Some(format!(
            "{}/{}",
            bucket_path(bucket),
            escape_permission_path(key)
        )),
        ShareTarget::Dataset { .. } => None,
    }
}

/// Whether a link to a bucket of `group_id` still opens it: the link's group owns the bucket, and the
/// link can have been made for it.
pub fn opens_bucket(link: &ShareLink, (group_id, known): (GroupId, bool)) -> bool {
    group_id == link.group_id && known
}

/// Whether a dataset link opens a part at `key` of `bucket`, a bucket of `group_id`, or a file of
/// `content` there. What others add to the dataset later opens no other bucket, nor does one that
/// got the name of a noted one after the link was made and so is not `known` to it.
pub fn opens_place(
    link: &ShareLink,
    (group_id, known): (GroupId, bool),
    (bucket, key): (&str, &str),
    content: Option<[u8; 32]>,
    folder: bool,
) -> bool {
    let ShareTarget::Dataset {
        places, contents, ..
    } = &link.target
    else {
        return true;
    };
    let own = group_id == link.group_id;
    // A noted bucket counts only while it belongs to the dataset's group.
    let noted = |place: &ShareTarget| match place {
        ShareTarget::Bucket { .. } => own && place.covers(bucket, key),
        _ => place.covers(bucket, key) && (!folder || place.prefix().is_some()),
    };
    // A link that does not note the dataset was made before its own buckets were noted.
    let whole = |place: &ShareTarget| !matches!(place, ShareTarget::Dataset { .. });
    // One that notes nothing opens what the dataset names, in buckets it can have been made for.
    let named = places
        .as_ref()
        .is_none_or(|places| (own && places.iter().all(whole)) || places.iter().any(noted));
    (named && known) || content.is_some_and(|content| contents.contains(&content))
}

/// A pattern that matches exactly `path`, whatever characters its key holds.
pub fn exact_pattern(path: &str) -> String {
    escape_permission_path(path)
}

/// The creator's context for one visit request, narrowed to `pattern` and the link's mode.
pub fn visit_context(link: &ShareLink, realm_id: RealmId, pattern: String) -> AuthContext {
    AuthContext {
        user_id: link.created_by,
        realm_id,
        path_restrictions: Some(vec![PathRestriction {
            pattern,
            permission: required_permission(link.mode),
        }]),
        session: Some(SessionRef {
            sid: link.id.to_string(),
            kind: SessionKind::Share,
            name: None,
            via: None,
        }),
    }
}

/// When a visit token issued at `now` ends: an hour later, never past the link's expiry.
pub fn visit_expiry(link: &ShareLink, now: u64) -> u64 {
    let end = now.saturating_add(VISIT_SECS);
    link.expires_at.map_or(end, |expiry| end.min(expiry))
}

/// The key an upload named `name` lands at: below the folder, or at the bucket root.
pub fn upload_key(target: &ShareTarget, name: &str) -> Result<String, ShareRuleError> {
    relative_path(name)?;
    let prefix = target.prefix().ok_or(ShareRuleError::UploadTarget)?;
    Ok(format!("{prefix}{name}"))
}

/// Whether a link to a whole bucket keeps `key` from its visitors, as the scripts of runs are. A
/// link that names a folder or file there itself shows it.
pub fn hidden_key(target: &ShareTarget, key: &str) -> bool {
    matches!(target, ShareTarget::Bucket { .. }) && key.starts_with(SCRIPTS_FOLDER)
}

/// The `n`th alternative to a taken key: `a/report (2).pdf` for `a/report.pdf`.
pub fn numbered_key(key: &str, n: u32) -> String {
    let (folder, name) = key
        .rsplit_once('/')
        .map_or(("", key), |(folder, name)| (folder, name));
    let (stem, extension) = match name.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() => (stem, Some(extension)),
        _ => (name, None),
    };
    let numbered = match extension {
        Some(extension) => format!("{stem} ({n}).{extension}"),
        None => format!("{stem} ({n})"),
    };
    match folder.is_empty() && !key.contains('/') {
        true => numbered,
        false => format!("{folder}/{numbered}"),
    }
}

/// Checks a visitor-given path: relative, no empty, `.` or `..` segments, no control characters.
pub fn relative_path(path: &str) -> Result<(), ShareRuleError> {
    let valid = !path.is_empty()
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..");
    valid.then_some(()).ok_or(ShareRuleError::Key)
}

#[cfg(test)]
#[path = "rules_tests.rs"]
mod tests;
