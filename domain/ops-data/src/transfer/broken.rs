//! Deletes the broken versions a storage check recorded while each is still broken, has no other
//! registered copy, is unchanged and held by no release; a User node deletes none.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::BlobEvent;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, BROKEN_VERSION_KEYSPACE,
    IMPORTED_OBJECT_KEYSPACE, MANAGED_COPY_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::managed_copy::{COPY_PAGE_LIMIT, version_scope};
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::storage::backend_import::{BackendImport, ImportedObject, object_key};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobLocationKey, BlobVersion, BucketInfo, ManagedCopyRecord,
    VersionKey, object_permission_path,
};
use aruna_core::structs::storage::broken::BrokenVersion;
use aruna_core::structs::storage::bucket_metadata::RELEASE_TAG;
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::groups::backends::backend_key;
use ulid::Ulid;

use crate::blob::import_rows::{ImportRowsError, SecondCopiesOperation, SecondCopy};
use crate::blob::migration::broken::{broken_page, broken_rows};
use crate::blob::migration::check::{CheckOutcome, CheckVersionError, CheckVersionOperation};
use crate::blob::migration::shared::MigrationError;
use crate::blob::unify::{holds_content, linked_content, usable_file};
use crate::replication::managed_read::LocalRoleOperation;
use crate::s3::imports::{ImportRuleError, ListImportsOperation};
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use crate::transfer::pinned::{PinnedError, RefusePinnedOperation, ReleaseGuards};
use crate::transfer::release::BucketScope;

/// Version rows of one key read per page while looking for files with a version's bytes.
const VERSION_PAGE: usize = 256;

type Turn<T> = Result<Next<T>, MigrationError>;

/// What one cleanup request did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Cleaned {
    pub deleted: u64,
    /// Recorded versions that changed since the check, whose bytes another copy or a realm
    /// holder may still hold, that a release pins, whose storage could not answer again, or
    /// whose delete failed; their rows stay.
    pub kept: u64,
    /// The kept versions this cleanup confirmed a release holds: release crates and versions the
    /// release check found pinned. A version kept earlier, on a device or for another copy, is
    /// not checked and not counted here.
    pub pinned: u64,
    /// Recorded versions whose storage has a file at the copy's place again, found by an
    /// existence request that reads no bytes; their rows are cleared.
    pub healed: u64,
    /// Recorded versions the caller may not delete; their rows stay.
    pub denied: u64,
    /// This node's kind in the realm config could not be confirmed, so it deleted nothing.
    pub role_unknown: bool,
    /// The key the next request starts after; `None` after the last page.
    pub next: Option<Key>,
    /// The scan budget ran out before one row the caller may delete was found.
    pub exhausted: bool,
}

/// Deletes up to `limit` recorded broken versions after `after`, authorized per path for `auth`,
/// each only while still broken, unchanged, held by no other copy or release and not on a User
/// node. At most `scan` rows are read; denied rows do not count toward `limit` nor name `next`.
#[derive(Debug, PartialEq)]
pub struct CleanBrokenOperation {
    scope: CleanScope,
    auth: AuthContext,
    after: Option<Key>,
    limit: usize,
    scan: usize,
    now_ms: u64,
    /// This node's role in the realm, read once before the first check.
    role: Option<NodeRole>,
    /// The group's import rules of the bucket, read once before the first copy lookup.
    rules: Option<Vec<BackendImport>>,
    /// The bucket's record, read once before the first release check.
    info: Option<BucketInfo>,
    step: CleanStep,
    rows: VecDeque<(VersionKey, BrokenVersion)>,
    more: Option<Key>,
    handled: usize,
    examined: usize,
    last: Option<Key>,
    cleaned: Cleaned,
}

#[derive(Debug, PartialEq)]
enum CleanStep {
    Page,
    Authorize(VersionKey, BrokenVersion),
    Role(VersionKey, BrokenVersion),
    /// Checks the copy again as the storage check does; the check writes or clears its row.
    Recheck(VersionKey, BrokenVersion),
    Rules(VersionKey, BrokenVersion),
    Copies(VersionKey, BrokenVersion),
    Bucket(VersionKey, BrokenVersion),
    Pins(VersionKey, BrokenVersion),
    Delete(VersionKey),
    Cleared(VersionKey, bool),
}

/// The bucket and the actor a cleanup deletes for.
#[derive(Debug, PartialEq)]
struct CleanScope {
    bucket: String,
    group_id: GroupId,
    realm_id: RealmId,
    node_id: NodeId,
    deleted_by: UserId,
    restrictions: Option<Vec<PathRestriction>>,
}

impl Operation for CleanBrokenOperation {
    type Output = Cleaned;
    type Error = MigrationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Cleaned> {
        self.read_page()
    }

    fn next(&mut self, result: IoResult) -> Turn<Cleaned> {
        match std::mem::replace(&mut self.step, CleanStep::Page) {
            CleanStep::Page => {
                let (rows, more) = result.page()?;
                self.rows = broken_rows(rows)?;
                self.more = more;
                self.next_row()
            }
            CleanStep::Authorize(key, row) => match result.child::<(), AuthorizeError>()? {
                Ok(()) => self.recheck(key, row),
                Err(AuthorizeError::PermissionDenied | AuthorizeError::Policy(_)) => {
                    self.cleaned.denied += 1;
                    self.next_row()
                }
                Err(error) => Err(MigrationError::failed(error)),
            },
            CleanStep::Role(key, row) => {
                let kind = result.child::<Option<RealmNodeKind>, IoError>()?;
                let role = NodeRole::of(kind.map_err(MigrationError::failed)?);
                self.cleaned.role_unknown = role == NodeRole::Unknown;
                self.role = Some(role);
                self.recheck(key, row)
            }
            CleanStep::Recheck(key, row) => self.rechecked(key, row, result.child()?),
            CleanStep::Rules(key, row) => {
                let rules = result.child::<Vec<BackendImport>, ImportRuleError>()?;
                let mut rules = rules.map_err(MigrationError::failed)?;
                // Every rule of the bucket counts: a disabled storage keeps serving its files.
                rules.retain(|rule| rule.bucket == self.scope.bucket);
                self.rules = Some(rules);
                self.other_copies(key, row)
            }
            CleanStep::Copies(key, row) => self.copies_checked(key, row, result.child()?),
            CleanStep::Bucket(key, row) => {
                let info = result.child::<BucketInfo, GetBucketError>()?;
                self.info = Some(info.map_err(MigrationError::failed)?);
                self.check_pins(key, row)
            }
            CleanStep::Pins(key, row) => self.pins_checked(key, row, result.child()?),
            CleanStep::Delete(key) => self.deleted(key, result.child()?),
            CleanStep::Cleared(key, deleted) => {
                result.done()?;
                self.cleaned.deleted += u64::from(deleted);
                self.handled_row(&key)
            }
        }
    }
}

impl CleanBrokenOperation {
    pub fn new(
        template: &DeleteObjectInput,
        auth: &AuthContext,
        after: Option<Key>,
        (limit, scan): (usize, usize),
    ) -> Self {
        Self {
            scope: CleanScope {
                bucket: template.bucket.clone(),
                group_id: template.group_id,
                realm_id: template.realm_id,
                node_id: template.node_id,
                deleted_by: template.deleted_by,
                restrictions: auth.path_restrictions.clone(),
            },
            auth: auth.clone(),
            after,
            limit,
            scan,
            now_ms: 0,
            role: None,
            rules: None,
            info: None,
            step: CleanStep::Page,
            rows: VecDeque::new(),
            more: None,
            handled: 0,
            examined: 0,
            last: None,
            cleaned: Cleaned::default(),
        }
    }

    fn finish(&mut self) -> Turn<Cleaned> {
        Ok(Next::Done(std::mem::take(&mut self.cleaned)))
    }

    fn read_page(&mut self) -> Turn<Cleaned> {
        if self.examined == self.scan {
            self.cleaned.exhausted = self.handled == 0;
            self.cleaned.next = self.last.take();
            return self.finish();
        }
        let page = self.limit.min(self.scan - self.examined);
        self.step = CleanStep::Page;
        let call = broken_page(&self.scope.bucket, self.after.take(), page)?;
        Ok(Next::Call(call))
    }

    fn next_row(&mut self) -> Turn<Cleaned> {
        let Some((key, row)) = self.rows.pop_front() else {
            return match self.more.take() {
                Some(next) => {
                    self.after = Some(next);
                    self.read_page()
                }
                None => self.finish(),
            };
        };
        if self.handled == self.limit {
            self.cleaned.next = self.last.take();
            return self.finish();
        }
        self.examined += 1;
        let scope = &self.scope;
        let path = object_permission_path(
            scope.realm_id,
            scope.group_id,
            scope.node_id,
            &key.bucket,
            &key.key,
        );
        let authorize = AuthorizeOperation::new(
            scope.realm_id,
            &self.auth,
            &path,
            &Permission::WRITE,
            PolicyRequestExtras::rest(),
        );
        self.step = CleanStep::Authorize(key, row);
        Ok(Next::Call(IoCall::child(authorize)))
    }

    fn recheck(&mut self, key: VersionKey, row: BrokenVersion) -> Turn<Cleaned> {
        let Some(role) = self.role else {
            let role = LocalRoleOperation::new(self.scope.realm_id);
            self.step = CleanStep::Role(key, row);
            return Ok(Next::Call(IoCall::child(role)));
        };
        let check = CheckVersionOperation::new(key.clone(), self.now_ms);
        let check = match role {
            NodeRole::Device => check.for_device(),
            NodeRole::Server | NodeRole::Unknown => check,
        };
        self.step = CleanStep::Recheck(key, row);
        Ok(Next::Call(IoCall::child(check)))
    }

    /// Only a copy the check still finds broken may go; a storage that cannot answer keeps it.
    fn rechecked(
        &mut self,
        key: VersionKey,
        row: BrokenVersion,
        checked: Result<CheckOutcome, CheckVersionError>,
    ) -> Turn<Cleaned> {
        match checked {
            // Only a confirmed server deletes: a realm holder may serve a device's version, and
            // a node of unknown role may be a device.
            Ok(CheckOutcome::Broken(_)) if self.role != Some(NodeRole::Server) => {
                self.cleaned.kept += 1;
            }
            // A crate goes only by its own explicit delete, so the pin checks of its members
            // never depend on the order of the rows.
            Ok(CheckOutcome::Broken(_)) if row.version.metadata.contains_key(RELEASE_TAG) => {
                self.cleaned.kept += 1;
                self.cleaned.pinned += 1;
            }
            Ok(CheckOutcome::Broken(_)) => return self.other_copies(key, row),
            Ok(CheckOutcome::Healthy) => self.cleaned.healed += 1,
            Ok(CheckOutcome::Skipped) => {}
            Err(error) => {
                tracing::warn!(
                    bucket = %key.bucket,
                    %error,
                    "Failed to check a broken version again"
                );
                self.cleaned.kept += 1;
            }
        }
        self.handled_row(&key)
    }

    fn other_copies(&mut self, key: VersionKey, row: BrokenVersion) -> Turn<Cleaned> {
        let Some(rules) = self.rules.as_ref() else {
            let rules = ListImportsOperation::new(self.scope.group_id);
            self.step = CleanStep::Rules(key, row);
            return Ok(Next::Call(IoCall::child(rules)));
        };
        let copies = OtherCopiesOperation::new(&key, &row.version, rules.clone());
        self.step = CleanStep::Copies(key, row);
        Ok(Next::Call(IoCall::child(copies)))
    }

    /// Keeps a version whose bytes another place may still hold, or whose places could not all
    /// be looked at.
    fn copies_checked(
        &mut self,
        key: VersionKey,
        row: BrokenVersion,
        found: Result<bool, MigrationError>,
    ) -> Turn<Cleaned> {
        match found {
            Ok(false) => return self.check_pins(key, row),
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(
                    bucket = %key.bucket,
                    %error,
                    "Failed to look for other copies of a broken version"
                );
            }
        }
        self.cleaned.kept += 1;
        self.handled_row(&key)
    }

    /// Refuses a version a release pins, as the S3 delete of one version does.
    fn check_pins(&mut self, key: VersionKey, row: BrokenVersion) -> Turn<Cleaned> {
        let Some(info) = self.info.as_ref() else {
            let read = GetBucketOperation::new(self.scope.bucket.clone());
            self.step = CleanStep::Bucket(key, row);
            return Ok(Next::Call(IoCall::child(read)));
        };
        let scope = BucketScope {
            realm_id: self.scope.realm_id,
            node_id: self.scope.node_id,
            bucket: &self.scope.bucket,
            info,
        };
        let refuse = RefusePinnedOperation::new(scope, &self.auth, (&key.key, key.version_id));
        self.step = CleanStep::Pins(key, row);
        Ok(Next::Call(IoCall::child(refuse)))
    }

    fn pins_checked(
        &mut self,
        key: VersionKey,
        row: BrokenVersion,
        refused: Result<ReleaseGuards, PinnedError>,
    ) -> Turn<Cleaned> {
        match refused {
            Ok(guards) => return self.delete(key, row, guards),
            Err(PinnedError::Version { .. }) => self.cleaned.pinned += 1,
            Err(error) => {
                tracing::warn!(
                    bucket = %key.bucket,
                    %error,
                    "Failed to check the releases of a broken version"
                );
            }
        }
        self.cleaned.kept += 1;
        self.handled_row(&key)
    }

    fn delete(
        &mut self,
        key: VersionKey,
        row: BrokenVersion,
        guards: ReleaseGuards,
    ) -> Turn<Cleaned> {
        let scope = &self.scope;
        let input = DeleteObjectInput {
            bucket: key.bucket.clone(),
            key: key.key.clone(),
            version_id: Some(key.version_id),
            group_id: scope.group_id,
            realm_id: scope.realm_id,
            node_id: scope.node_id,
            deleted_by: scope.deleted_by,
        };
        let mut delete = DeleteObjectOperation::new(input)
            .with_restrictions(scope.restrictions.clone())
            .with_expected(row.version);
        // A release published since the pin check fails the delete in its own transaction.
        if !guards.is_empty() {
            delete = delete.with_fence(guards, Vec::new());
        }
        self.step = CleanStep::Delete(key);
        Ok(Next::Call(IoCall::child(delete)))
    }

    fn handled_row(&mut self, key: &VersionKey) -> Turn<Cleaned> {
        self.handled += 1;
        self.last = Some(key.to_bytes()?.into());
        self.next_row()
    }

    /// A version deleted meanwhile only leaves its row behind.
    fn deleted(
        &mut self,
        key: VersionKey,
        outcome: Result<DeleteObjectResult, DeleteObjectError>,
    ) -> Turn<Cleaned> {
        let deleted = match outcome {
            Ok(_) => true,
            Err(DeleteObjectError::NoSuchVersion) => false,
            Err(error) => {
                if error != DeleteObjectError::VersionChanged {
                    tracing::warn!(bucket = %key.bucket, %error, "Failed to delete a broken version");
                }
                self.cleaned.kept += 1;
                return self.handled_row(&key);
            }
        };
        let row = (BROKEN_VERSION_KEYSPACE, key.to_bytes()?.into());
        self.step = CleanStep::Cleared(key, deleted);
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }
}

/// What this node may do with a broken version, by its kind in the realm config.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NodeRole {
    Server,
    Device,
    /// Not confirmed: no net handle, no readable config, or a node the config does not list.
    Unknown,
}

impl NodeRole {
    fn of(kind: Option<RealmNodeKind>) -> Self {
        match kind {
            Some(RealmNodeKind::User { .. }) => Self::Device,
            Some(RealmNodeKind::Server | RealmNodeKind::Management) => Self::Server,
            None => Self::Unknown,
        }
    }
}

/// Whether a version's bytes may still be on hand besides the object its location row names. A
/// local copy registered elsewhere counts as registered, any one while that row is gone; every
/// other place counts once a probe finds it or cannot tell.
#[derive(Debug, PartialEq)]
struct OtherCopiesOperation {
    key: VersionKey,
    location: Option<BlobLocationKey>,
    /// The version's content and tenant storage under the copy unification's rules.
    content: Option<([u8; 32], Vec<u8>)>,
    own: Option<BackendLocation>,
    rules: Vec<BackendImport>,
    versions: Option<PrefixPages>,
    /// The versions of the key with this content, this one included.
    ids: Vec<Ulid>,
    probes: VecDeque<Probe>,
    step: CopiesStep,
}

#[derive(Debug, PartialEq)]
enum CopiesStep {
    Location,
    Managed,
    Versions,
    Linked,
    Probe,
}

/// One place that may still hold a version's bytes.
#[derive(Clone, Debug, PartialEq)]
enum Probe {
    /// A linked file an import registered.
    File(BackendLocation),
    /// The file a location row names that another version with the same bytes reads.
    Row(BlobLocationKey),
    /// The file a version was imported from.
    Origin {
        backend_id: Ulid,
        path: String,
        version_id: Ulid,
    },
}

/// What a probe found at one place.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Presence {
    Present,
    Absent,
    Unknown,
}

impl Operation for OtherCopiesOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        let Some(location) = self.location.as_ref() else {
            return Ok(Next::Done(true));
        };
        let read = read_row(BLOB_LOCATIONS_KEYSPACE, location.to_bytes());
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            CopiesStep::Location => {
                let own = result.value()?;
                let own = own.map(|value| BackendLocation::from_bytes(value.as_ref()));
                self.own = own.transpose()?;
                let scope = version_scope(&self.key).map_err(MigrationError::failed)?;
                self.step = CopiesStep::Managed;
                Ok(Next::Call(IoCall::Page {
                    space: MANAGED_COPY_KEYSPACE,
                    prefix: scope,
                    after: None,
                    limit: COPY_PAGE_LIMIT,
                }))
            }
            CopiesStep::Managed => {
                let (rows, more) = result.page()?;
                // A version with more registrations than one page surely has another copy.
                let mut other = more.is_some();
                for (_, value) in rows {
                    let record = ManagedCopyRecord::from_bytes(value.as_ref())?;
                    other |= self.other(&record.location);
                }
                if other {
                    return Ok(Next::Done(true));
                }
                // Only a version on tenant storage shares its bytes with other linked files.
                if self.content.is_none() {
                    return self.linked();
                }
                let prefix = VersionKey::object_prefix(&self.key.bucket, &self.key.key)?;
                let pages = PrefixPages::new(BLOB_VERSIONS_KEYSPACE, prefix, VERSION_PAGE);
                let call = pages.call();
                (self.versions, self.step) = (Some(pages), CopiesStep::Versions);
                Ok(Next::Call(call))
            }
            CopiesStep::Versions => self.versions_read(result),
            CopiesStep::Linked => {
                let copies = result.child::<Vec<SecondCopy>, ImportRowsError>()??;
                for (file, _, version_id) in copies {
                    let own = version_id == self.key.version_id;
                    let same = (self.content.as_ref()).is_some_and(|it| holds_content(&file, it));
                    if (own || same) && self.other(&file) {
                        self.probes.push_front(Probe::File(file));
                    }
                }
                self.next_probe()
            }
            CopiesStep::Probe => match result.child::<Presence, MigrationError>()? {
                Ok(Presence::Absent) => self.next_probe(),
                // A place found, or one no probe could answer, keeps the version.
                Ok(Presence::Present | Presence::Unknown) | Err(_) => Ok(Next::Done(true)),
            },
        }
    }
}

impl OtherCopiesOperation {
    fn new(key: &VersionKey, version: &BlobVersion, rules: Vec<BackendImport>) -> Self {
        Self {
            key: key.clone(),
            location: version.location_key(),
            content: linked_content(version).map(|(content, _)| content),
            own: None,
            rules,
            versions: None,
            ids: vec![key.version_id],
            probes: VecDeque::new(),
            step: CopiesStep::Location,
        }
    }

    /// Keeps only the key's versions with this content, the files the others read and the files
    /// they were imported from, which raw imports of equal bytes share no location row for.
    fn versions_read(&mut self, result: IoResult) -> Turn<bool> {
        let pages = self.versions.as_mut();
        let pages = pages.ok_or_else(|| MigrationError::failed("the versions were not paged"))?;
        for (row, value) in pages.take(result)? {
            let id = VersionKey::from_bytes(row.as_ref())?;
            let version = BlobVersion::from_bytes(value.as_ref())?;
            let content = linked_content(&version).map(|(content, _)| content);
            if id.key != self.key.key || content != self.content {
                continue;
            }
            if id.version_id != self.key.version_id {
                self.ids.push(id.version_id);
                let row = version.location_key();
                let row = row.filter(|row| Some(row) != self.location.as_ref());
                self.probes.extend(row.map(Probe::Row));
            }
            let Some(VersionOrigin::Storage {
                backend_id, key, ..
            }) = version.origin
            else {
                continue;
            };
            if !self.own_file(backend_id, &key) {
                self.probes.push_back(Probe::Origin {
                    backend_id,
                    path: key,
                    version_id: id.version_id,
                });
            }
        }
        if !pages.done() {
            return Ok(Next::Call(pages.call()));
        }
        self.linked()
    }

    /// Looks up the linked files the import rules registered for the versions with this content.
    fn linked(&mut self) -> Turn<bool> {
        let place = (self.key.bucket.as_str(), self.key.key.as_str());
        let copies = SecondCopiesOperation::for_rules(&self.rules, place, &self.ids)?;
        self.step = CopiesStep::Linked;
        Ok(Next::Call(IoCall::child(copies)))
    }

    /// Probes the next place; with every place found gone the version has no other copy.
    fn next_probe(&mut self) -> Turn<bool> {
        let Some(probe) = self.probes.pop_front() else {
            return Ok(Next::Done(false));
        };
        let probe = ProbeCopyOperation::new(probe, &self.rules, self.own.as_ref());
        self.step = CopiesStep::Probe;
        Ok(Next::Call(IoCall::child(probe)))
    }

    fn other(&self, location: &BackendLocation) -> bool {
        (self.own.as_ref()).is_none_or(|own| !location.same_object(own))
    }

    /// Whether `path` on group storage `backend_id` is the object the location row names.
    fn own_file(&self, backend_id: Ulid, path: &str) -> bool {
        (self.own.as_ref()).is_some_and(|own| {
            own.backend == BackendRef::Group(backend_id) && own.backend_path == path
        })
    }
}

/// Finds whether one place still holds a version's bytes. A file on a group storage whose record
/// is gone is absent; an origin file is absent once an import record gives its path to another
/// version.
#[derive(Debug, PartialEq)]
struct ProbeCopyOperation {
    probe: Probe,
    /// The import records of an origin file under each rule on its storage.
    records: Vec<Key>,
    own: Option<BackendLocation>,
    step: ProbeStep,
}

#[derive(Debug, PartialEq)]
enum ProbeStep {
    Row,
    Records,
    Storage,
    Stat,
}

impl Operation for ProbeCopyOperation {
    type Output = Presence;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<Presence> {
        let backend = match &self.probe {
            Probe::File(file) => file.backend.clone(),
            Probe::Row(row) => {
                let read = read_row(BLOB_LOCATIONS_KEYSPACE, row.to_bytes());
                self.step = ProbeStep::Row;
                return Ok(Next::Call(read));
            }
            Probe::Origin { backend_id, .. } if self.records.is_empty() => {
                BackendRef::Group(*backend_id)
            }
            Probe::Origin { .. } => {
                let reads = (self.records.iter())
                    .map(|row| (IMPORTED_OBJECT_KEYSPACE, row.clone()))
                    .collect();
                self.step = ProbeStep::Records;
                return Ok(Next::Call(IoCall::Read(reads)));
            }
        };
        Ok(self.storage(&backend))
    }

    fn next(&mut self, result: IoResult) -> Turn<Presence> {
        match self.step {
            ProbeStep::Row => {
                let file = result.value()?;
                let file = file.map(|value| BackendLocation::from_bytes(value.as_ref()));
                let Some(file) = file.transpose()? else {
                    return Ok(Next::Done(Presence::Absent));
                };
                let own = (self.own.as_ref()).is_some_and(|own| file.same_object(own));
                if own || !usable_file(&file) {
                    return Ok(Next::Done(Presence::Absent));
                }
                let backend = file.backend.clone();
                self.probe = Probe::File(file);
                Ok(self.storage(&backend))
            }
            ProbeStep::Records => {
                let Probe::Origin {
                    backend_id,
                    version_id,
                    ..
                } = &self.probe
                else {
                    return Err(MigrationError::failed("records read for another probe"));
                };
                let (backend_id, version_id) = (*backend_id, *version_id);
                let mut named = Vec::new();
                for row in result.values()?.into_iter().flatten() {
                    named.push(ImportedObject::from_bytes(row.as_ref())?.version_id);
                }
                // The file now belongs to another version, so it holds no proof of these bytes.
                if !named.is_empty() && !named.contains(&version_id) {
                    return Ok(Next::Done(Presence::Absent));
                }
                Ok(self.storage(&BackendRef::Group(backend_id)))
            }
            ProbeStep::Storage => match result.value()? {
                None => Ok(Next::Done(Presence::Absent)),
                Some(_) => Ok(self.stat()),
            },
            ProbeStep::Stat => match result.blob()? {
                BlobEvent::CopyStat { exists } | BlobEvent::PlainStat { exists, .. } => {
                    Ok(Next::Done(match exists {
                        true => Presence::Present,
                        false => Presence::Absent,
                    }))
                }
                BlobEvent::Error(_) => Ok(Next::Done(Presence::Unknown)),
                other => Err(IoError::Unexpected {
                    expected: "BlobEvent::CopyStat or BlobEvent::PlainStat",
                    got: other.label(),
                }
                .into()),
            },
        }
    }
}

impl ProbeCopyOperation {
    fn new(probe: Probe, rules: &[BackendImport], own: Option<&BackendLocation>) -> Self {
        let records = match &probe {
            Probe::Origin {
                backend_id, path, ..
            } => (rules.iter())
                .filter(|rule| rule.backend_id == *backend_id)
                .map(|rule| object_key(rule.import_id, path))
                .collect(),
            Probe::File(_) | Probe::Row(_) => Vec::new(),
        };
        Self {
            probe,
            records,
            own: own.cloned(),
            step: ProbeStep::Storage,
        }
    }

    /// Reads the record of a group storage first: without it the storage and its files are gone.
    fn storage(&mut self, backend: &BackendRef) -> Next<Presence> {
        let BackendRef::Group(backend_id) = backend else {
            return self.stat();
        };
        self.step = ProbeStep::Storage;
        Next::Call(read_row(STORAGE_BACKEND_KEYSPACE, backend_key(*backend_id)))
    }

    fn stat(&mut self) -> Next<Presence> {
        self.step = ProbeStep::Stat;
        let stat = match &self.probe {
            Probe::Origin {
                backend_id, path, ..
            } => BlobEffect::StatPlain {
                backend: BackendRef::Group(*backend_id),
                path: path.clone(),
            },
            Probe::File(file) => BlobEffect::StatCopy {
                location: file.clone(),
            },
            // A row probe becomes a file probe once its row is read.
            Probe::Row(_) => return Next::Done(Presence::Unknown),
        };
        Next::Call(IoCall::Effect(Box::new(Effect::blob(stat))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::BlobError;
    use aruna_core::events::Event;
    use aruna_core::keyspaces::BUCKET_RELEASE_KEYSPACE;
    use aruna_core::structs::checksum::HASH_BLAKE3;
    use aruna_core::structs::storage::blob::{BackendRef, ManagedCopyState};
    use aruna_core::structs::storage::broken::BrokenReason;
    use aruna_core::structs::storage::format::{Compression, EncodingClass, StoredFormat};
    use aruna_core::types::Value;
    use std::collections::HashMap;
    use std::fmt::Debug;
    use std::time::SystemTime;
    use ulid::Ulid;

    use crate::testing::import_rule;

    fn empty_page() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    fn template() -> DeleteObjectInput {
        let realm_id = RealmId::from_bytes([3; 32]);
        DeleteObjectInput {
            bucket: "bucket".to_string(),
            key: String::new(),
            version_id: None,
            group_id: Ulid::from_bytes([5; 16]),
            realm_id,
            node_id: iroh::SecretKey::from_bytes(&[6; 32]).public(),
            deleted_by: UserId::local(Ulid::from_bytes([4; 16]), realm_id),
        }
    }

    fn cleaner(limit: usize, scan: usize) -> CleanBrokenOperation {
        let template = template();
        let auth = AuthContext {
            user_id: template.deleted_by,
            realm_id: template.realm_id,
            path_restrictions: None,
            session: None,
        };
        CleanBrokenOperation::new(&template, &auth, None, (limit, scan))
    }

    fn answer<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + Debug + PartialEq + 'static,
        E: Send + Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    /// The answer to the node role lookup.
    fn role(kind: Option<RealmNodeKind>) -> IoResult {
        answer::<_, IoError>(Ok(kind))
    }

    fn device() -> RealmNodeKind {
        RealmNodeKind::User {
            owner: Default::default(),
        }
    }

    fn bucket() -> BucketInfo {
        BucketInfo {
            group_id: Ulid::from_bytes([5; 16]),
            created_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
    }

    fn broken_row(reason: BrokenReason) -> BrokenVersion {
        let version = BlobVersion::materialized(
            [4; 32],
            BackendRef::node_default(),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        BrokenVersion {
            reason,
            version,
            found_at_ms: 1,
        }
    }

    /// A cleaner that read the recorded `row`, may delete it and now asks for the node's role.
    fn authorized(row: BrokenVersion) -> (CleanBrokenOperation, VersionKey) {
        let mut clean = cleaner(10, 5);
        let key = VersionKey::new("bucket", "genes/a.faa", Ulid::from_bytes([7; 16]));
        let rows: Vec<(Key, Value)> = vec![(
            key.to_bytes().unwrap().into(),
            row.to_bytes().unwrap().into(),
        )];
        clean.first().unwrap();
        let turn = clean.next(IoResult::Page { rows, next: None });
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = clean.next(answer::<(), AuthorizeError>(Ok(())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        (clean, key)
    }

    /// The same cleaner on a server node, now checking the copy again.
    fn rechecking(reason: BrokenReason) -> (CleanBrokenOperation, VersionKey) {
        let (mut clean, key) = authorized(broken_row(reason));
        let turn = clean.next(role(Some(RealmNodeKind::Server)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        (clean, key)
    }

    /// A cleaner whose copy is still broken and that now looks for another copy under the
    /// bucket's import rules.
    fn copies_asked() -> (CleanBrokenOperation, VersionKey) {
        let (mut clean, key) = rechecking(BrokenReason::MissingBlob);
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        let rules = ListImportsOperation::new(template().group_id);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(rules))));
        let mut other = import_rule();
        other.bucket = "other".to_string();
        let rules = vec![import_rule(), other];
        let turn = clean.next(answer::<_, ImportRuleError>(Ok(rules)));
        // Only the rules of the cleaned bucket reach the lookup.
        let version = broken_row(BrokenReason::MissingBlob).version;
        let copies = OtherCopiesOperation::new(&key, &version, vec![import_rule()]);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(copies))));
        (clean, key)
    }

    /// A cleaner whose copy is still broken, has no other copy and now checks the releases.
    fn pin_checking() -> (CleanBrokenOperation, VersionKey) {
        let (mut clean, key) = copies_asked();
        let turn = clean.next(answer::<_, MigrationError>(Ok(false)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = clean.next(answer::<_, GetBucketError>(Ok(bucket())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        (clean, key)
    }

    /// A linked file with the version's bytes at `path` on the storage of the import rule.
    fn location(path: &str, seed: u8) -> BackendLocation {
        BackendLocation {
            backend: BackendRef::Group(import_rule().backend_id),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: String::new(),
            backend_path: path.to_string(),
            ulid: Ulid::from_bytes([seed; 16]),
            format: StoredFormat::default(),
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![4u8; 32])]),
        }
    }

    /// A version with these bytes on the import rule's storage, imported from `origin`.
    fn linked_version(encoding: EncodingClass, origin: Option<&str>) -> BlobVersion {
        let mut version = BlobVersion::materialized(
            [4; 32],
            BackendRef::Group(import_rule().backend_id),
            encoding,
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        version.origin = origin.map(|path| VersionOrigin::Storage {
            backend_id: import_rule().backend_id,
            key: path.to_string(),
            job_id: None,
        });
        version
    }

    fn version_key(seed: u8) -> VersionKey {
        VersionKey::new("bucket", "genes/a.faa", Ulid::from_bytes([seed; 16]))
    }

    /// A copy lookup of `version` with `own` as the object its location row names, and the
    /// answer to its `managed` registrations.
    fn looking(
        version: &BlobVersion,
        own: Option<&BackendLocation>,
        managed: Vec<BackendLocation>,
    ) -> (OtherCopiesOperation, Turn<bool>) {
        let key = version_key(7);
        let mut copies = OtherCopiesOperation::new(&key, version, vec![import_rule()]);
        assert!(matches!(copies.first(), Ok(Next::Call(IoCall::Read(_)))));
        let own = own.map(|own| Value::from(own.to_bytes().unwrap()));
        let turn = copies.next(IoResult::Values(vec![own]));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let node = iroh::SecretKey::from_bytes(&[6; 32]).public();
        let rows = (managed.into_iter())
            .map(|copy| {
                let state = ManagedCopyState::Registered;
                let record = ManagedCopyRecord::new(key.clone(), node, copy, Vec::new(), 1, state);
                let record = record.unwrap();
                let row = record.key().to_bytes().unwrap();
                (Key::from(row), Value::from(record.to_bytes().unwrap()))
            })
            .collect();
        let turn = copies.next(IoResult::Page { rows, next: None });
        (copies, turn)
    }

    /// Answers the page of the key's `versions`, then expects the linked copy lookup of `ids`.
    fn paged(copies: &mut OtherCopiesOperation, versions: Vec<(u8, BlobVersion)>, ids: &[u8]) {
        let rows: Vec<(Key, Value)> = (versions.into_iter())
            .map(|(seed, version)| {
                let row = version_key(seed).to_bytes().unwrap();
                (Key::from(row), Value::from(version.to_bytes().unwrap()))
            })
            .collect();
        let turn = copies.next(IoResult::Page { rows, next: None });
        let ids: Vec<Ulid> = ids
            .iter()
            .map(|seed| Ulid::from_bytes([*seed; 16]))
            .collect();
        let place = ("bucket", "genes/a.faa");
        let lookup = SecondCopiesOperation::for_rules(&[import_rule()], place, &ids);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(lookup.unwrap()))));
    }

    /// Answers the linked copy lookup with `files`, each registered for the version `seed`.
    fn linked(copies: &mut OtherCopiesOperation, files: Vec<(BackendLocation, u8)>) -> Turn<bool> {
        let prefix = VersionKey::object_prefix("bucket", "genes/a.faa").unwrap();
        let found: Vec<SecondCopy> = (files.into_iter())
            .map(|(file, seed)| {
                let path = file.backend_path.as_bytes();
                let index = [&import_rule().import_id.to_bytes()[..], &prefix[..], path].concat();
                (file, Key::from(index), Ulid::from_bytes([seed; 16]))
            })
            .collect();
        copies.next(answer::<_, ImportRowsError>(Ok(found)))
    }

    /// Expects `turn` to probe `probe` and answers it with `presence`.
    fn probed(
        copies: &mut OtherCopiesOperation,
        turn: Turn<bool>,
        (probe, own): (Probe, Option<&BackendLocation>),
        presence: Presence,
    ) -> Turn<bool> {
        let expected = ProbeCopyOperation::new(probe, &[import_rule()], own);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(expected))));
        copies.next(answer::<_, MigrationError>(Ok(presence)))
    }

    fn blob_event(event: BlobEvent) -> IoResult {
        IoResult::Event(Box::new(Event::blob(event)))
    }

    #[test]
    fn spent_scan_exhausted() {
        let done = cleaner(10, 0).first();
        let expected = Cleaned {
            exhausted: true,
            ..Cleaned::default()
        };
        assert_eq!(done, Ok(Next::Done(expected)));
    }

    #[test]
    fn empty_page_ends() {
        let mut clean = cleaner(10, 5);
        assert!(matches!(clean.first(), Ok(Next::Call(IoCall::Page { .. }))));
        assert_eq!(clean.next(empty_page()), Ok(Next::Done(Cleaned::default())));
    }

    #[test]
    fn enabled_storage_kept() {
        // An earlier check saw a disabled storage as removed; it still serves the copy.
        let (mut clean, _) = rechecking(BrokenReason::StorageRemoved);
        let healthy = answer::<_, CheckVersionError>(Ok(CheckOutcome::Healthy));
        let expected = Cleaned {
            healed: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(healthy), Ok(Next::Done(expected)));
    }

    #[test]
    fn unanswered_check_kept() {
        // A storage that cannot answer proves nothing, so the version stays recorded.
        let (mut clean, _) = rechecking(BrokenReason::MissingBlob);
        let error = CheckVersionError::Blob(BlobError::ReadError("timed out".to_string()));
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        let failed = answer::<CheckOutcome, _>(Err(error));
        assert_eq!(clean.next(failed), Ok(Next::Done(expected)));
    }

    #[test]
    fn device_broken_kept() {
        // On a device a realm holder may serve the version, so nothing is deleted.
        let (mut clean, key) = authorized(broken_row(BrokenReason::MissingBlob));
        let turn = clean.next(role(Some(device())));
        let check = CheckVersionOperation::new(key, 0).for_device();
        assert_eq!(turn, Ok(Next::Call(IoCall::child(check))));
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        assert_eq!(turn, Ok(Next::Done(expected)));
    }

    #[test]
    fn unknown_role_kept() {
        // A node the realm config does not list may be a device, so nothing is deleted.
        let (mut clean, key) = authorized(broken_row(BrokenReason::MissingBlob));
        let turn = clean.next(role(None));
        let check = CheckVersionOperation::new(key, 0);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(check))));
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        let expected = Cleaned {
            kept: 1,
            role_unknown: true,
            ..Cleaned::default()
        };
        assert_eq!(turn, Ok(Next::Done(expected)));
    }

    #[test]
    fn release_crate_kept() {
        // A broken release crate is neither looked up nor deleted, whatever rows follow it.
        let mut row = broken_row(BrokenReason::MissingBlob);
        row.version
            .metadata
            .insert(RELEASE_TAG.to_string(), "6.0".to_string());
        let (mut clean, _) = authorized(row);
        let turn = clean.next(role(Some(RealmNodeKind::Server)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        let expected = Cleaned {
            kept: 1,
            pinned: 1,
            ..Cleaned::default()
        };
        assert_eq!(turn, Ok(Next::Done(expected)));
    }

    #[test]
    fn other_copy_kept() {
        // Another place may still hold the version's bytes, so nothing is deleted.
        let (mut clean, _) = copies_asked();
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        let found = answer::<_, MigrationError>(Ok(true));
        assert_eq!(clean.next(found), Ok(Next::Done(expected)));
    }

    #[test]
    fn managed_copy_found() {
        // The version's own registration and one on another local storage.
        let own = location("raw/a.faa~01", 1);
        let mut archived = own.clone();
        archived.backend = BackendRef::Node("archive".to_string());
        let version = linked_version(EncodingClass::Raw, None);
        let (_, turn) = looking(&version, Some(&own), vec![own.clone(), archived]);
        assert_eq!(turn, Ok(Next::Done(true)));
    }

    #[test]
    fn linked_file_found() {
        // The import registered the lost file and an intact second file for the version.
        let own = location("raw/a.faa~01", 1);
        let version = linked_version(EncodingClass::Raw, None);
        let (mut copies, _) = looking(&version, Some(&own), vec![own.clone()]);
        paged(&mut copies, vec![(7, version)], &[7]);
        let second = location("raw/a.faa", 2);
        let turn = linked(&mut copies, vec![(own.clone(), 7), (second.clone(), 7)]);
        let probe = (Probe::File(second), Some(&own));
        let found = probed(&mut copies, turn, probe, Presence::Present);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn shared_import_kept() {
        // Two imported files with equal bytes share the older file's raw location. The older
        // file is gone; the newer version's own file still holds the bytes.
        let own = location("raw/x.txt~01", 1);
        let older = linked_version(EncodingClass::Raw, Some("raw/x.txt~01"));
        let newer = linked_version(EncodingClass::Raw, Some("raw/x.txt~02"));
        let (mut copies, _) = looking(&newer, Some(&own), vec![own.clone()]);
        paged(&mut copies, vec![(9, older), (7, newer)], &[7, 9]);
        let turn = linked(&mut copies, Vec::new());
        let origin = Probe::Origin {
            backend_id: import_rule().backend_id,
            path: "raw/x.txt~02".to_string(),
            version_id: Ulid::from_bytes([7; 16]),
        };
        let probe = (origin, Some(&own));
        let found = probed(&mut copies, turn, probe, Presence::Present);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn lost_duplicates_deleted() {
        // Another version reads a file with the same bytes; it and its origin are gone too.
        let own = location("raw/a.faa~07", 7);
        let id = own.ulid;
        let version = linked_version(EncodingClass::Plain { location: id }, None);
        let plain = EncodingClass::Plain {
            location: Ulid::from_bytes([2; 16]),
        };
        let other = linked_version(plain, Some("raw/a.faa"));
        let row = other.location_key().unwrap();
        let (mut copies, _) = looking(&version, Some(&own), vec![own.clone()]);
        paged(&mut copies, vec![(7, version), (9, other)], &[7, 9]);
        let turn = linked(&mut copies, Vec::new());
        let probe = (Probe::Row(row), Some(&own));
        let turn = probed(&mut copies, turn, probe, Presence::Absent);
        let origin = Probe::Origin {
            backend_id: import_rule().backend_id,
            path: "raw/a.faa".to_string(),
            version_id: Ulid::from_bytes([9; 16]),
        };
        let probe = (origin, Some(&own));
        let found = probed(&mut copies, turn, probe, Presence::Absent);
        assert_eq!(found, Ok(Next::Done(false)));
    }

    #[test]
    fn unknown_probe_kept() {
        let own = location("raw/a.faa~01", 1);
        let version = linked_version(EncodingClass::Raw, None);
        let (mut copies, _) = looking(&version, Some(&own), vec![own.clone()]);
        paged(&mut copies, vec![(7, version)], &[7]);
        let second = location("raw/a.faa", 2);
        let turn = linked(&mut copies, vec![(second.clone(), 7)]);
        let probe = (Probe::File(second), Some(&own));
        let found = probed(&mut copies, turn, probe, Presence::Unknown);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn node_copy_unpaged() {
        // A version on node storage shares no linked file, so the key's versions stay unread.
        let version = broken_row(BrokenReason::MissingBlob).version;
        let (_, turn) = looking(&version, None, Vec::new());
        let place = ("bucket", "genes/a.faa");
        let ids = [Ulid::from_bytes([7; 16])];
        let lookup = SecondCopiesOperation::for_rules(&[import_rule()], place, &ids);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(lookup.unwrap()))));
    }

    #[test]
    fn origin_file_present() {
        let path = "raw/x.txt~02";
        let probe = Probe::Origin {
            backend_id: import_rule().backend_id,
            path: path.to_string(),
            version_id: Ulid::from_bytes([7; 16]),
        };
        let mut probe = ProbeCopyOperation::new(probe, &[import_rule()], None);
        let record = object_key(import_rule().import_id, path);
        let reads = IoCall::Read(vec![(IMPORTED_OBJECT_KEYSPACE, record)]);
        assert_eq!(probe.first(), Ok(Next::Call(reads)));
        let object = ImportedObject::written(Ulid::from_bytes([7; 16]), path.to_string(), 4, None);
        let object = Value::from(object.to_bytes().unwrap());
        let turn = probe.next(IoResult::Values(vec![Some(object)]));
        let storage = backend_key(import_rule().backend_id);
        let storage = read_row(STORAGE_BACKEND_KEYSPACE, storage);
        assert_eq!(turn, Ok(Next::Call(storage)));
        let turn = probe.next(IoResult::Values(vec![Some(Value::from(vec![1]))]));
        assert!(matches!(
            &turn,
            Ok(Next::Call(IoCall::Effect(effect)))
                if matches!(effect.as_ref().as_blob(), Some(BlobEffect::StatPlain { .. }))
        ));
        let stat = blob_event(BlobEvent::PlainStat {
            exists: true,
            version: None,
        });
        assert_eq!(probe.next(stat), Ok(Next::Done(Presence::Present)));
    }

    #[test]
    fn origin_given_away() {
        // The import record of the path now names another version, which holds other bytes.
        let path = "raw/x.txt~02";
        let probe = Probe::Origin {
            backend_id: import_rule().backend_id,
            path: path.to_string(),
            version_id: Ulid::from_bytes([7; 16]),
        };
        let mut probe = ProbeCopyOperation::new(probe, &[import_rule()], None);
        probe.first().unwrap();
        let object = ImportedObject::written(Ulid::from_bytes([9; 16]), path.to_string(), 4, None);
        let object = Value::from(object.to_bytes().unwrap());
        let turn = probe.next(IoResult::Values(vec![Some(object)]));
        assert_eq!(turn, Ok(Next::Done(Presence::Absent)));
    }

    #[test]
    fn row_file_absent() {
        let other = location("raw/a.faa", 2);
        let row = linked_version(EncodingClass::Raw, None)
            .location_key()
            .unwrap();
        let mut probe = ProbeCopyOperation::new(Probe::Row(row), &[], None);
        assert!(matches!(probe.first(), Ok(Next::Call(IoCall::Read(_)))));
        let file = Value::from(other.to_bytes().unwrap());
        let turn = probe.next(IoResult::Values(vec![Some(file)]));
        let storage = backend_key(import_rule().backend_id);
        let storage = read_row(STORAGE_BACKEND_KEYSPACE, storage);
        assert_eq!(turn, Ok(Next::Call(storage)));
        let turn = probe.next(IoResult::Values(vec![Some(Value::from(vec![1]))]));
        assert!(matches!(
            &turn,
            Ok(Next::Call(IoCall::Effect(effect)))
                if matches!(effect.as_ref().as_blob(), Some(BlobEffect::StatCopy { .. }))
        ));
        let stat = blob_event(BlobEvent::CopyStat { exists: false });
        assert_eq!(probe.next(stat), Ok(Next::Done(Presence::Absent)));
    }

    #[test]
    fn removed_storage_absent() {
        // A storage whose record is gone holds none of its files any more.
        let file = Probe::File(location("raw/a.faa", 2));
        let mut probe = ProbeCopyOperation::new(file, &[], None);
        probe.first().unwrap();
        let turn = probe.next(IoResult::Values(vec![None]));
        assert_eq!(turn, Ok(Next::Done(Presence::Absent)));
    }

    #[test]
    fn stat_error_unknown() {
        let file = Probe::File(location("raw/a.faa", 2));
        let mut probe = ProbeCopyOperation::new(file, &[], None);
        probe.first().unwrap();
        probe
            .next(IoResult::Values(vec![Some(Value::from(vec![1]))]))
            .unwrap();
        let error = BlobError::ReadError("timed out".to_string());
        let turn = probe.next(blob_event(BlobEvent::Error(error)));
        assert_eq!(turn, Ok(Next::Done(Presence::Unknown)));
    }

    #[test]
    fn pinned_version_kept() {
        let (mut clean, key) = pin_checking();
        let pinned = PinnedError::Version {
            key: key.key,
            version_id: key.version_id,
        };
        let expected = Cleaned {
            kept: 1,
            pinned: 1,
            ..Cleaned::default()
        };
        let refused = answer::<ReleaseGuards, _>(Err(pinned));
        assert_eq!(clean.next(refused), Ok(Next::Done(expected)));
    }

    #[test]
    fn unchecked_pins_kept() {
        // A release that could not be read may pin the version, so it stays.
        let (mut clean, _) = pin_checking();
        let unchecked = PinnedError::Unchecked("a release crate could not be read".to_string());
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        let refused = answer::<ReleaseGuards, _>(Err(unchecked));
        assert_eq!(clean.next(refused), Ok(Next::Done(expected)));
    }

    #[test]
    fn fenced_delete_kept() {
        // The delete keeps the release guard, so a release published after the pin check fails
        // it in its own transaction, and the version stays recorded.
        let (mut clean, key) = pin_checking();
        let marker = Key::from(b"bucket".to_vec());
        let guards: ReleaseGuards = vec![(BUCKET_RELEASE_KEYSPACE, marker, None)];
        let turn = clean.next(answer::<_, PinnedError>(Ok(guards.clone())));
        let input = DeleteObjectInput {
            key: key.key.clone(),
            version_id: Some(key.version_id),
            ..template()
        };
        let delete = DeleteObjectOperation::new(input)
            .with_restrictions(None)
            .with_expected(broken_row(BrokenReason::MissingBlob).version)
            .with_fence(guards, Vec::new());
        assert_eq!(turn, Ok(Next::Call(IoCall::child(delete))));
        let refused = answer::<DeleteObjectResult, _>(Err(DeleteObjectError::FenceTaken));
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(refused), Ok(Next::Done(expected)));
    }

    #[test]
    fn unpinned_broken_deleted() {
        let (mut clean, key) = pin_checking();
        let marker = Key::from(b"bucket".to_vec());
        let guards: ReleaseGuards = vec![(BUCKET_RELEASE_KEYSPACE, marker, None)];
        let turn = clean.next(answer::<_, PinnedError>(Ok(guards)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let deleted = DeleteObjectResult {
            version_id: key.version_id,
            delete_marker: false,
        };
        let turn = clean.next(answer::<_, DeleteObjectError>(Ok(deleted)));
        let row = Key::from(key.to_bytes().unwrap());
        let cleared = IoCall::Delete(vec![(BROKEN_VERSION_KEYSPACE, row)]);
        assert_eq!(turn, Ok(Next::Call(cleared)));
        let expected = Cleaned {
            deleted: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(IoResult::Done), Ok(Next::Done(expected)));
    }
}
