//! Stores the data files of plain RO-Crate pushes in the dataset's storage location.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::git::{
    FileChangeKind, GitEffect, GitEvent, LfsObject, PendingMerge, StoredObject, ZERO_OID,
};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::repo_layout::{
    Layout, StoredFile, data_path, entity_path, git_copy, is_file, name_planned, name_stored,
    unstored_paths,
};
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::Hasher;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::data::identity::{
    CONTENT_URL, DataIdentity, LOCAL_PATH, ObjectLocation, text_values,
};
use aruna_core::structs::storage::dataset_location::DatasetLocation;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::GroupId;
use bytes::Bytes;
use serde_json::Value;
use tracing::warn;

use super::calls::{git_call, git_event};
use super::objects::{self, Blob};
use super::project::author;
use super::{GitError, download, lfs, location, publish};
use crate::metadata::global_entries::split_version;
use crate::transfer::copy::{
    CopyObjectError, CopyObjectInput, CopyObjectOperation, CopyReferences, CopyResultData,
    CopySourceConditions,
};
use aruna_core::git::GitNode;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

type Document = MetadataRegistryRecord;

/// Pushed files are stored in the realm that holds the document.
fn pusher(document: &Document, merge: &PendingMerge) -> AuthContext {
    AuthContext {
        realm_id: document.realm_id,
        ..author(merge.user_id)
    }
}

/// What a push to main stores: the location, its bucket here, and the changed files.
#[derive(Debug, PartialEq)]
pub(super) struct PushTarget {
    location: DatasetLocation,
    bucket: Option<BucketInfo>,
    /// Every file of the commit, looked up only for a check.
    files: BTreeSet<String>,
    changed: BTreeSet<String>,
    /// Files stored so far, reused when the metadata update is retried.
    stored: BTreeMap<String, StoredFile>,
}

impl PushTarget {
    /// The location of this push, for matching pushed paths to stored entities.
    pub(super) fn location(&self) -> &DatasetLocation {
        &self.location
    }

    /// Whether the files of this push can be stored here.
    pub(super) fn stores(&self) -> bool {
        self.bucket.is_some()
    }

    /// The graph `jsonld` with its files named as after storing them, which stores nothing.
    pub(super) fn named(&self, jsonld: &str) -> Result<String, GitError> {
        let mut value: Value = serde_json::from_str(jsonld).map_err(|_| GitError::Invalid)?;
        let files = (&self.files, &self.changed);
        name_planned(&mut value, files, &self.location);
        Ok(value.to_string())
    }
}

/// What the pending call of finding a push target answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TargetStep {
    Layout,
    Location,
    Bucket,
    Diff,
}

/// The storage target of a plain RO-Crate push, or `None` for an ARC push. A location whose
/// bucket is missing here or not writable leaves the files unstored until a later push.
pub(super) fn target(
    node: &GitNode,
    document: &Document,
    merge: &PendingMerge,
) -> PushTargetOperation {
    PushTargetOperation {
        node: node.node(),
        document: document.clone(),
        merge: merge.clone(),
        planned: false,
        files: None,
        step: TargetStep::Layout,
        location: None,
        bucket: None,
    }
}

/// Like [`target`] for a check that must change nothing: with every file of the commit and without
/// a bucket, which is not looked for and not made.
pub(super) fn planned_target(
    node: &GitNode,
    document: &Document,
    merge: &PendingMerge,
) -> PushTargetOperation {
    PushTargetOperation {
        planned: true,
        ..target(node, document, merge)
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct PushTargetOperation {
    node: Option<NodeId>,
    document: Document,
    merge: PendingMerge,
    planned: bool,
    files: Option<BTreeSet<String>>,
    step: TargetStep,
    location: Option<DatasetLocation>,
    bucket: Option<BucketInfo>,
}

type TargetTurn = Result<Next<Option<PushTarget>>, GitError>;

impl Operation for PushTargetOperation {
    type Output = Option<PushTarget>;
    type Error = GitError;

    fn first(&mut self) -> TargetTurn {
        let layout = GitEffect::Layout {
            document_id: self.document.document_id,
            revision: self.merge.new.clone(),
        };
        Ok(Next::Call(git_call(layout, self.merge.user_id)))
    }

    fn next(&mut self, result: IoResult) -> TargetTurn {
        match self.step {
            TargetStep::Layout => {
                if !matches!(git_event(result)?, GitEvent::Layout(Some(Layout::RoCrate))) {
                    return Ok(Next::Done(None));
                }
                self.step = TargetStep::Location;
                let effective = location::effective(&self.document);
                Ok(Next::Call(IoCall::child(effective)))
            }
            TargetStep::Location => {
                let (chosen, _) = result.child::<(DatasetLocation, bool), GitError>()??;
                if self.planned {
                    self.location = Some(chosen);
                    return Ok(self.diff());
                }
                let auth = pusher(&self.document, &self.merge);
                let check = location::writable(self.node, &auth, &self.document, &chosen);
                self.location = Some(chosen);
                self.step = TargetStep::Bucket;
                Ok(Next::Call(IoCall::child(check)))
            }
            TargetStep::Bucket => {
                self.bucket = match result.child::<BucketInfo, GitError>()? {
                    Ok(bucket) => Some(bucket),
                    Err(error) => {
                        warn!(document_id = %self.document.document_id, %error,
                            "Pushed files stay unstored; the storage location is not writable here");
                        None
                    }
                };
                Ok(self.diff())
            }
            TargetStep::Diff => {
                let GitEvent::Diff(changes) = git_event(result)? else {
                    return Err(GitError::Unavailable);
                };
                let paths = (changes.into_iter())
                    .filter(|change| change.change != FileChangeKind::Deleted)
                    .map(|change| change.path)
                    .collect();
                if self.planned && self.files.is_none() {
                    self.files = Some(paths);
                    return Ok(self.diff());
                }
                Ok(Next::Done(Some(PushTarget {
                    location: self.location.take().ok_or(IoError::Unfinished)?,
                    bucket: self.bucket.take(),
                    files: self.files.take().unwrap_or_default(),
                    changed: paths,
                    stored: BTreeMap::new(),
                })))
            }
        }
    }
}

impl PushTargetOperation {
    /// Asks for the changed files, or first for every file of the commit that a check needs.
    fn diff(&mut self) -> Next<Option<PushTarget>> {
        let merge = &self.merge;
        let every = self.planned && self.files.is_none();
        let diff = GitEffect::Diff {
            document_id: self.document.document_id,
            from: (!every && merge.old != ZERO_OID).then(|| merge.old.clone()),
            to: merge.new.clone(),
        };
        self.step = TargetStep::Diff;
        Next::Call(git_call(diff, merge.user_id))
    }
}

/// The target with the files stored so far, and the rewritten graph when anything changed.
pub(super) type StoredFiles = (PushTarget, Option<String>);

/// Stores every file the merged graph still needs and names the entities by content.
pub(super) fn store_files(
    node: &GitNode,
    document: &Document,
    merge: &PendingMerge,
    target: PushTarget,
    jsonld: &str,
) -> StoreFilesOperation {
    StoreFilesOperation {
        node: node.clone(),
        document: document.clone(),
        merge: merge.clone(),
        target: Some(target),
        jsonld: jsonld.to_string(),
        value: Value::Null,
        paths: VecDeque::new(),
        path: None,
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct StoreFilesOperation {
    node: GitNode,
    document: Document,
    merge: PendingMerge,
    target: Option<PushTarget>,
    jsonld: String,
    value: Value,
    paths: VecDeque<String>,
    path: Option<String>,
}

type FilesTurn = Result<Next<StoredFiles>, GitError>;

impl StoreFilesOperation {
    fn target(&self) -> Result<&PushTarget, IoError> {
        self.target.as_ref().ok_or(IoError::Unfinished)
    }

    fn next_path(&mut self) -> FilesTurn {
        while let Some(path) = self.paths.pop_front() {
            let target = self.target()?;
            if target.stored.contains_key(&path) {
                continue;
            }
            let bucket = target.bucket.clone().ok_or(IoError::Unfinished)?;
            let scope = (&self.document, &self.merge, &target.location);
            let store = store_file(&self.node, scope, bucket, &path);
            self.path = Some(path);
            return Ok(Next::Call(IoCall::child(store)));
        }
        let target = self.target.take().ok_or(IoError::Unfinished)?;
        let named = name_stored(&mut self.value, &target.stored);
        let graph = named.then(|| self.value.to_string());
        Ok(Next::Done((target, graph)))
    }
}

/// Writes the `localPath` of changed files whose path only their storage place names, as that of
/// files that were added in the bucket. A named version and a path of another entity stay as is.
fn add_paths(document: &mut Value, target: &PushTarget) {
    let Some(graph) = document["@graph"].as_array_mut() else {
        return;
    };
    let mut taken: BTreeSet<String> = graph.iter().filter_map(entity_path).collect();
    for entity in graph.iter_mut() {
        if !is_file(entity) || entity_path(entity).is_some() {
            continue;
        }
        let urls = text_values(entity.get(CONTENT_URL));
        let id = entity["@id"].as_str().unwrap_or_default();
        let named = DataIdentity::read(id, &urls);
        if named.exact.is_some() || matches!(named.global, Some(GlobalId::Version { .. })) {
            continue;
        }
        let path = named.location.and_then(|place| {
            let (key, version) = split_version(&place.key)?;
            let path = target.location.path(&place.bucket, key)?;
            version.is_none().then(|| path.to_string())
        });
        if let Some(path) = path.filter(|path| target.changed.contains(path))
            && taken.insert(path.clone())
        {
            entity[LOCAL_PATH] = path.into();
        }
    }
}

/// The ids of the stored files among `changed`, with their paths in the repository.
fn stale_ids(document: &Value, changed: &BTreeSet<String>) -> BTreeMap<String, String> {
    let entities = document["@graph"].as_array().into_iter().flatten();
    (entities.filter(|entity| is_file(entity)))
        .filter_map(|entity| {
            let id = entity["@id"]
                .as_str()
                .filter(|id| data_path(id).is_none())?;
            let path = entity_path(entity).filter(|path| changed.contains(path))?;
            Some((id.to_string(), path))
        })
        .collect()
}

impl Operation for StoreFilesOperation {
    type Output = StoredFiles;
    type Error = GitError;

    fn first(&mut self) -> FilesTurn {
        let mut value: Value = serde_json::from_str(&self.jsonld).map_err(|_| GitError::Invalid)?;
        let target = self.target()?;
        add_paths(&mut value, target);
        if target.bucket.is_none() {
            let target = self.target.take().ok_or(IoError::Unfinished)?;
            // A stored file that changed is named as a new one again. Its old bytes are then not
            // shown for the pushed ones, and a later push stores it.
            let stale = stale_ids(&value, &target.changed);
            git_copy(&mut value, &stale);
            let graph = (!stale.is_empty()).then(|| value.to_string());
            return Ok(Next::Done((target, graph)));
        }
        self.paths = unstored_paths(&value, &target.changed)
            .into_iter()
            .collect();
        self.value = value;
        self.next_path()
    }

    fn next(&mut self, result: IoResult) -> FilesTurn {
        let file = result.child::<Option<StoredFile>, GitError>()??;
        let path = self.path.take().ok_or(IoError::Unfinished)?;
        if let Some(file) = file {
            let target = self.target.as_mut().ok_or(IoError::Unfinished)?;
            target.stored.insert(path, file);
        }
        self.next_path()
    }
}

/// The bytes of a pushed file: a plain Git blob, or the LFS object its pointer names.
#[derive(Debug, PartialEq)]
enum Content {
    Blob(Bytes),
    Lfs(StoredObject),
}

impl Content {
    fn sha256(&self) -> String {
        match self {
            Self::Blob(bytes) => Hasher::new_with_bytes(bytes)
                .to_map()
                .get("sha256")
                .map(hex::encode)
                .unwrap_or_default(),
            Self::Lfs(object) => object.sha256.clone(),
        }
    }
}

/// What the pending call of storing one file answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FileStep {
    Read,
    Authorize,
    Locate,
    Existing,
    Write,
}

/// Stores one repository file at its key; `None` when the commit has no such file or its LFS
/// content is unknown here.
fn store_file(
    node: &GitNode,
    (document, merge, location): (&Document, &PendingMerge, &DatasetLocation),
    bucket: BucketInfo,
    path: &str,
) -> StoreFileOperation {
    StoreFileOperation {
        node: node.clone(),
        document: document.clone(),
        revision: merge.new.clone(),
        auth: pusher(document, merge),
        name: location.bucket.to_string(),
        key: location.key(path),
        path: path.to_string(),
        bucket,
        step: FileStep::Read,
        file: None,
        content: None,
    }
}

#[derive(Debug, PartialEq)]
struct StoreFileOperation {
    node: GitNode,
    document: Document,
    revision: String,
    auth: AuthContext,
    name: String,
    key: String,
    path: String,
    bucket: BucketInfo,
    step: FileStep,
    file: Option<Bytes>,
    content: Option<Content>,
}

type FileTurn = Result<Next<Option<StoredFile>>, GitError>;

impl StoreFileOperation {
    fn find_existing(&mut self, content: Content) -> FileTurn {
        self.content = Some(content);
        self.step = FileStep::Existing;
        let scope = (self.name.as_str(), self.bucket.group_id);
        let read = objects::described(self.node.node(), scope, &self.key, None);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn finish(stored: StoredObject) -> FileTurn {
        Ok(Next::Done(Some(StoredFile {
            hash: stored.blake3,
            location: ObjectLocation {
                bucket: stored.bucket,
                key: stored.key,
            },
            size: stored.size,
        })))
    }
}

impl Operation for StoreFileOperation {
    type Output = Option<StoredFile>;
    type Error = GitError;

    fn first(&mut self) -> FileTurn {
        let read = GitEffect::ReadFile {
            document_id: self.document.document_id,
            revision: self.revision.clone(),
            path: self.path.clone(),
        };
        Ok(Next::Call(git_call(read, self.auth.user_id)))
    }

    fn next(&mut self, result: IoResult) -> FileTurn {
        match self.step {
            FileStep::Read => {
                let GitEvent::File(bytes) = git_event(result)? else {
                    return Err(GitError::Unavailable);
                };
                let Some(bytes) = bytes else {
                    return Ok(Next::Done(None));
                };
                self.file = Some(bytes);
                let auth = &self.auth;
                let node = self.node.node().ok_or(GitError::Unavailable)?;
                let group_id = self.bucket.group_id;
                let target =
                    object_permission_path(auth.realm_id, group_id, node, &self.name, &self.key);
                let extras = PolicyRequestExtras::operation("s3.PutObject");
                let check = AuthorizeOperation::new(
                    auth.realm_id,
                    auth,
                    &target,
                    &Permission::WRITE,
                    extras,
                );
                self.step = FileStep::Authorize;
                Ok(Next::Call(IoCall::child(check)))
            }
            FileStep::Authorize => {
                result.child::<(), AuthorizeError>()??;
                let bytes = self.file.take().ok_or(IoError::Unfinished)?;
                match LfsObject::from_pointer(&bytes) {
                    Some(pointer) => {
                        self.step = FileStep::Locate;
                        let find = lfs::locate(&self.document, &pointer.oid);
                        Ok(Next::Call(IoCall::child(find)))
                    }
                    None => self.find_existing(Content::Blob(bytes)),
                }
            }
            FileStep::Locate => match result.child::<Option<StoredObject>, GitError>()?? {
                Some(source) => self.find_existing(Content::Lfs(source)),
                None => Ok(Next::Done(None)),
            },
            FileStep::Existing => {
                let existing = result.child::<Option<StoredObject>, GitError>()??;
                let content = self.content.take().ok_or(IoError::Unfinished)?;
                let sha256 = content.sha256();
                if let Some(existing) = existing.filter(|existing| existing.sha256 == sha256) {
                    return Self::finish(existing);
                }
                let write = write_content(self, content, sha256);
                self.step = FileStep::Write;
                Ok(Next::Call(IoCall::child(write)))
            }
            FileStep::Write => Self::finish(result.child::<StoredObject, GitError>()??),
        }
    }
}

/// What the pending call of writing a file's content answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteStep {
    Start,
    Copy,
    Copied,
    Holders,
    Open,
    Put,
}

/// Copies LFS content held here on the server; other content streams through a put.
fn write_content(
    file: &StoreFileOperation,
    content: Content,
    sha256: String,
) -> WriteContentOperation {
    WriteContentOperation {
        node: file.node.clone(),
        auth: file.auth.clone(),
        document: file.document.clone(),
        name: file.name.clone(),
        bucket: Some(file.bucket.clone()),
        key: file.key.clone(),
        sha256,
        content: Some(content),
        source: None,
        step: WriteStep::Start,
    }
}

#[derive(Debug, PartialEq)]
struct WriteContentOperation {
    node: GitNode,
    auth: AuthContext,
    document: Document,
    name: String,
    bucket: Option<BucketInfo>,
    key: String,
    sha256: String,
    content: Option<Content>,
    source: Option<StoredObject>,
    step: WriteStep,
}

type WriteTurn = Result<Next<StoredObject>, GitError>;

impl WriteContentOperation {
    fn source(&self) -> Result<&StoredObject, IoError> {
        self.source.as_ref().ok_or(IoError::Unfinished)
    }

    fn put(&mut self, size: u64, body: Blob) -> WriteTurn {
        let bucket = self.bucket.take().ok_or(IoError::Unfinished)?;
        let key = std::mem::take(&mut self.key);
        let put = objects::put(
            (self.node.node(), &self.node.routing),
            &self.auth,
            (self.name.as_str(), bucket),
            (key, size, Some(self.sha256.as_str())),
            body,
        );
        self.step = WriteStep::Put;
        Ok(Next::Call(IoCall::child(put)))
    }
}

impl Operation for WriteContentOperation {
    type Output = StoredObject;
    type Error = GitError;

    fn first(&mut self) -> WriteTurn {
        match self.content.take().ok_or(IoError::Unfinished)? {
            Content::Blob(bytes) => {
                let size = bytes.len() as u64;
                self.put(size, BackendStream::once(bytes))
            }
            Content::Lfs(source) => {
                let copy = objects::copy(&self.document, &source.sha256);
                self.source = Some(source);
                self.step = WriteStep::Copy;
                Ok(Next::Call(IoCall::child(copy)))
            }
        }
    }

    fn next(&mut self, result: IoResult) -> WriteTurn {
        match self.step {
            WriteStep::Start => Err(IoError::Unfinished.into()),
            WriteStep::Copy => {
                let own = result.child::<Option<StoredObject>, GitError>()??;
                let source = self.source()?;
                let here = (Some(source.node_id) == self.node.node()).then(|| source.clone());
                if let Some(local) = own.or(here)
                    && let Some(group_id) = local.group_id
                {
                    let bucket = self.bucket.take().ok_or(IoError::Unfinished)?;
                    let copy = CopiedOperation {
                        routing: self.node.routing.clone(),
                        node: self.node.node(),
                        auth: self.auth.clone(),
                        source: local,
                        source_group: group_id,
                        name: self.name.clone(),
                        group_id: bucket.group_id,
                        key: std::mem::take(&mut self.key),
                        step: CopyStep::Authorize,
                    };
                    self.step = WriteStep::Copied;
                    return Ok(Next::Call(IoCall::child(copy)));
                }
                let holders = publish::holders(self.node.node(), &self.document);
                self.step = WriteStep::Holders;
                Ok(Next::Call(IoCall::child(holders)))
            }
            WriteStep::Holders => {
                let holders = result.child::<Vec<NodeId>, GitError>()??;
                let source = self.source()?;
                let open = download::open(
                    self.node.node(),
                    &self.auth,
                    &self.document,
                    source,
                    &holders,
                );
                self.step = WriteStep::Open;
                Ok(Next::Call(IoCall::child(open)))
            }
            WriteStep::Open => {
                let blob = result.child::<Blob, GitError>()??;
                let size = self.source()?.size;
                self.put(size, blob)
            }
            WriteStep::Copied | WriteStep::Put => {
                Ok(Next::Done(result.child::<StoredObject, GitError>()??))
            }
        }
    }
}

/// What the pending call of a server-side copy answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CopyStep {
    Authorize,
    Config,
    Copy,
    Describe,
}

/// A server-side copy of an object of this node, authorized as a read of the source.
#[derive(Debug, PartialEq)]
struct CopiedOperation {
    routing: aruna_core::structs::storage::routing::NodeRouting,
    node: Option<NodeId>,
    auth: AuthContext,
    source: StoredObject,
    source_group: GroupId,
    name: String,
    group_id: GroupId,
    key: String,
    step: CopyStep,
}

impl Operation for CopiedOperation {
    type Output = StoredObject;
    type Error = GitError;

    fn first(&mut self) -> WriteTurn {
        let (auth, source) = (&self.auth, &self.source);
        let path = object_permission_path(
            auth.realm_id,
            self.source_group,
            source.node_id,
            &source.bucket,
            &source.key,
        );
        let extras = PolicyRequestExtras::operation("s3.GetObject");
        let check = AuthorizeOperation::new(auth.realm_id, auth, &path, &Permission::READ, extras);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> WriteTurn {
        match self.step {
            CopyStep::Authorize => {
                result.child::<(), AuthorizeError>()??;
                self.step = CopyStep::Config;
                let config = GetConfigOperation::new(self.auth.realm_id);
                Ok(Next::Call(IoCall::child(config)))
            }
            CopyStep::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|_| GitError::Unavailable)?;
                let (auth, source) = (&self.auth, &self.source);
                let input = CopyObjectInput {
                    source_bucket: source.bucket.clone(),
                    source_key: source.key.clone(),
                    source_version_id: Some(source.version_id),
                    source_group_id: self.source_group,
                    source_auth_context: auth.clone(),
                    dest_bucket: self.name.clone(),
                    dest_key: self.key.clone(),
                    user_id: auth.user_id,
                    group_id: self.group_id,
                    realm_id: auth.realm_id,
                    node_id: source.node_id,
                    quota_ceiling: config.quota.effective_group_ceiling(&self.group_id),
                    conditions: CopySourceConditions::default(),
                    metadata: None,
                    restrictions: auth.path_restrictions.clone(),
                    references: CopyReferences::Materialize,
                    job_id: None,
                };
                self.step = CopyStep::Copy;
                let copy = CopyObjectOperation::new(input, self.routing.clone());
                Ok(Next::Call(IoCall::child(copy)))
            }
            CopyStep::Copy => {
                let copied = result.child::<CopyResultData, CopyObjectError>()?;
                let copied = copied.map_err(|_| GitError::Unavailable)?;
                self.step = CopyStep::Describe;
                let read = objects::described(
                    self.node,
                    (self.name.as_str(), self.group_id),
                    &self.key,
                    Some(copied.version_id),
                );
                Ok(Next::Call(IoCall::child(read)))
            }
            CopyStep::Describe => {
                let stored = result.child::<Option<StoredObject>, GitError>()??;
                Ok(Next::Done(stored.ok_or(GitError::Unavailable)?))
            }
        }
    }
}

#[cfg(test)]
#[path = "dataset_tests.rs"]
mod tests;
