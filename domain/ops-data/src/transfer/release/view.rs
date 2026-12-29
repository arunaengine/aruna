//! Lists the files one release pins, page by page, from its release crate: the exact version id
//! and size of every key, so a reader can browse and read the bucket as of the release.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::bucket_metadata::ReleasePointer;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::release::{CrateBytes, CrateRead, CrateReadError};
use aruna_core::structs::storage::replication::W3idIdentifier;
use serde_json::Value;
use thiserror::Error;
use ulid::Ulid;

use super::access::LoadAccessOperation;
use super::holder::ReadCrateOperation;
use super::{Access, BucketScope, ReleaseError};

/// The most entries one page lists.
pub const MAX_PAGE: usize = 1000;

#[derive(Debug, Error, PartialEq)]
pub enum ViewError {
    #[error("the release crate version does not exist")]
    Missing,
    #[error("the version is not a release")]
    NoRelease,
    #[error("the caller may not read the release crate")]
    Forbidden,
    #[error("the release crate cannot be read now: {0}")]
    Unavailable(String),
    #[error("the release crate is not valid JSON")]
    Malformed,
    #[error("could not read the release crate: {0}")]
    Io(#[from] IoError),
}

/// One file a release pins, as its crate names it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnedFile {
    pub key: String,
    pub version_id: Ulid,
    pub size: u64,
    /// The exact id the crate names the version by.
    pub id: String,
    /// The content id, when the bytes had a known BLAKE3 at publication.
    pub content_id: Option<String>,
}

/// Which entries of the release one page lists.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FilePage {
    /// Only keys under this prefix.
    pub prefix: String,
    /// Groups keys below the next `/` after `prefix` into folders.
    pub folders: bool,
    /// The entry name the page starts after.
    pub after: Option<String>,
    pub limit: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReleaseView {
    pub label: String,
    /// The prefix the release pinned.
    pub prefix: String,
    pub files: Vec<PinnedFile>,
    /// Folder names ending with `/`, when `folders` was asked.
    pub folders: Vec<String>,
    /// The entry name the next page starts after; `None` on the last page.
    pub next: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct ViewConfig {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub info: BucketInfo,
    pub auth: AuthContext,
    /// The release crate's key and version.
    pub key: String,
    pub version_id: Ulid,
    pub page: FilePage,
}

/// Reads one release crate version with the caller's identity, checks its release tag and
/// lists one page of the files it pins.
#[derive(Debug, PartialEq)]
pub struct ReleaseViewOperation {
    config: ViewConfig,
}

impl ReleaseViewOperation {
    pub fn new(config: ViewConfig) -> Self {
        Self { config }
    }

    fn on_crate(&self, read: Result<CrateBytes, CrateReadError>) -> Result<ReleaseView, ViewError> {
        let read = match read {
            Ok(read) => read,
            Err(CrateReadError::Missing) => return Err(ViewError::Missing),
            Err(CrateReadError::Failed(reason)) => return Err(ViewError::Unavailable(reason)),
        };
        let pointer =
            ReleasePointer::of(&self.config.key, &read.metadata).ok_or(ViewError::NoRelease)?;
        let crate_json: Value =
            serde_json::from_slice(&read.bytes).map_err(|_| ViewError::Malformed)?;
        let (files, folders, next) = page(pinned_files(&crate_json), &self.config.page);
        Ok(ReleaseView {
            label: pointer.label,
            prefix: pointer.prefix,
            files,
            folders,
            next,
        })
    }
}

impl Operation for ReleaseViewOperation {
    type Output = ReleaseView;
    type Error = ViewError;

    fn first(&mut self) -> Result<Next<ReleaseView>, ViewError> {
        let config = &self.config;
        let read = CrateRead {
            bucket: config.bucket.clone(),
            key: config.key.clone(),
            version_id: config.version_id,
            group_id: config.info.group_id,
            auth: config.auth.clone(),
            realm_id: config.realm_id,
            node_id: config.node_id,
        };
        Ok(Next::Call(IoCall::child(ReadCrateOperation::new(read))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ReleaseView>, ViewError> {
        let read = result.child::<(CrateBytes, u64), CrateReadError>()?;
        Ok(Next::Done(self.on_crate(read.map(|(found, _)| found))?))
    }
}

/// The version an id names, on one node or in the whole realm.
fn version_of(id: &str) -> Option<Ulid> {
    match W3idIdentifier::parse(id).ok()? {
        W3idIdentifier::VersionedObject(arn) => Some(arn.version),
        W3idIdentifier::Global(GlobalId::Version { version_id, .. }) => Some(version_id),
        _ => None,
    }
}

/// The key and version that a file of a release crate pins. An id of one node holds the key; one of
/// the whole realm does not, so its entity names it, or the version counts under every key.
pub(super) fn pin_of(entity: &Value) -> Option<(Option<String>, Ulid)> {
    let id = entity["@id"].as_str()?;
    let key = match W3idIdentifier::parse(id).ok()? {
        W3idIdentifier::VersionedObject(arn) => Some(arn.key),
        _ => entity["name"].as_str().map(str::to_string),
    };
    Some((key, version_of(id)?))
}

/// The files a release crate pins, in key order; entities without a key or version are left out.
fn pinned_files(crate_json: &Value) -> Vec<PinnedFile> {
    let graph = crate_json["@graph"].as_array().into_iter().flatten();
    let mut files: Vec<PinnedFile> = graph
        .filter(|entity| entity["@type"] == "File")
        .filter_map(|entity| {
            let id = entity["@id"].as_str()?;
            let version_id = version_of(id)?;
            Some(PinnedFile {
                key: entity["name"].as_str()?.to_string(),
                version_id,
                size: entity["contentSize"].as_str()?.parse().ok()?,
                id: id.to_string(),
                content_id: entity["identifier"].as_str().map(str::to_string),
            })
        })
        .collect();
    files.sort_by(|left, right| left.key.cmp(&right.key));
    files
}

/// One page of `files` under the page's prefix, folders grouped when asked, after `after`.
/// Keys are sorted, so the keys of one folder follow each other and names only grow.
fn page(files: Vec<PinnedFile>, page: &FilePage) -> (Vec<PinnedFile>, Vec<String>, Option<String>) {
    let limit = page.limit.clamp(1, MAX_PAGE);
    let after = page.after.as_deref().unwrap_or_default();
    let (mut listed, mut folders, mut last) = (Vec::new(), Vec::new(), None::<String>);
    for file in files
        .into_iter()
        .filter(|file| file.key.starts_with(&page.prefix))
    {
        let rest = &file.key[page.prefix.len()..];
        let folder = (page.folders)
            .then(|| rest.find('/'))
            .flatten()
            .map(|index| format!("{}{}", page.prefix, &rest[..=index]));
        let name = folder.clone().unwrap_or_else(|| file.key.clone());
        if name.as_str() <= after || last.as_ref() == Some(&name) {
            continue;
        }
        if listed.len() + folders.len() == limit {
            return (listed, folders, last);
        }
        last = Some(name);
        match folder {
            Some(folder) => folders.push(folder),
            None => listed.push(file),
        }
    }
    (listed, folders, None)
}

#[derive(Debug, PartialEq)]
enum CheckedStep {
    Access,
    View,
}

/// Lists one page of a release's files after checking the caller may read its crate.
#[derive(Debug, PartialEq)]
pub struct CheckedViewOperation {
    load: Option<LoadAccessOperation>,
    config: Option<ViewConfig>,
    step: CheckedStep,
}

impl CheckedViewOperation {
    pub fn new(
        scope: BucketScope<'_>,
        auth: &AuthContext,
        (key, version_id): (&str, Ulid),
        page: FilePage,
    ) -> Self {
        Self {
            load: Some(LoadAccessOperation::new(scope, auth)),
            config: Some(ViewConfig {
                realm_id: scope.realm_id,
                node_id: scope.node_id,
                bucket: scope.bucket.to_string(),
                info: scope.info.clone(),
                auth: auth.clone(),
                key: key.to_string(),
                version_id,
                page,
            }),
            step: CheckedStep::Access,
        }
    }
}

impl Operation for CheckedViewOperation {
    type Output = ReleaseView;
    type Error = ViewError;

    fn first(&mut self) -> Result<Next<ReleaseView>, ViewError> {
        let load = self.load.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(load)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ReleaseView>, ViewError> {
        match self.step {
            CheckedStep::Access => {
                let access = (result.child::<Access, ReleaseError>()?)
                    .map_err(|error| ViewError::Unavailable(error.to_string()))?;
                let config = self.config.take().ok_or(IoError::Unfinished)?;
                if !access.0.allows(Some(&config.key), &Permission::READ) {
                    return Err(ViewError::Forbidden);
                }
                self.step = CheckedStep::View;
                Ok(Next::Call(IoCall::child(ReleaseViewOperation::new(config))))
            }
            CheckedStep::View => Ok(Next::Done(result.child::<ReleaseView, ViewError>()??)),
        }
    }
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
