//! Deletes the broken versions a storage check recorded while each is still broken, has no other
//! registered copy, is unchanged and held by no release; a User node deletes none.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, BROKEN_VERSION_KEYSPACE,
    IMPORT_DISCOVERY_KEYSPACE, IMPORT_PATTERN_KEYSPACE, IMPORTED_OBJECT_KEYSPACE,
    MANAGED_COPY_KEYSPACE,
};
use aruna_core::managed_copy::{COPY_PAGE_LIMIT, version_scope};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, object_key, object_prefix, read_patterns,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobLocationKey, BlobVersion, BucketInfo, ManagedCopyRecord,
    VersionKey, object_permission_path,
};
use aruna_core::structs::storage::broken::BrokenVersion;
use aruna_core::structs::storage::bucket_metadata::RELEASE_TAG;
use aruna_core::structs::storage::discovery::DiscoveryRules;
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use ulid::Ulid;

use crate::blob::import_rows::{ImportRowsError, SecondCopiesOperation, SecondCopy};
use crate::blob::migration::broken::{broken_page, broken_rows};
use crate::blob::migration::check::{CheckOutcome, CheckVersionError, CheckVersionOperation};
use crate::blob::migration::shared::MigrationError;
use crate::replication::managed_read::LocalRoleOperation;
use crate::s3::imports::{ImportRuleError, ListImportsOperation};
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use crate::transfer::pinned::{PinnedError, RefusePinnedOperation, ReleaseGuards};
use crate::transfer::release::BucketScope;

/// Rows read per page while looking through the versions and import rows of one key.
const VERSION_PAGE: usize = 256;
/// Runner time after which a request starts no further row once it handled one and answers with
/// its cursor; well inside the REST deadline, as the last row may still take a while.
const WORK_BUDGET_MS: u64 = 30_000;

type Turn<T> = Result<Next<T>, MigrationError>;
type DeleteTurn = Result<Next<Option<DeleteObjectResult>>, DeleteObjectError>;

/// What one cleanup request did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Cleaned {
    pub deleted: u64,
    /// Recorded versions that changed since the check, for which this node records another
    /// place for their bytes, that a realm holder may serve, that a release pins, whose storage
    /// could not answer again, or whose delete failed; their rows stay.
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
    started_ms: u64,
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

    /// A broken row goes after its version was deleted; no check records a missing version.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Cleaned> {
        self.started_ms = self.now_ms;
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
            started_ms: 0,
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
        if self.handled == self.limit || self.spent() {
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

    /// Whether the request handled a row and used up its time, so it answers with a cursor.
    fn spent(&self) -> bool {
        self.handled > 0 && self.now_ms.saturating_sub(self.started_ms) >= WORK_BUDGET_MS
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
            .with_expected(row.version.clone());
        // A release published since the pin check fails the delete in its own transaction.
        if !guards.is_empty() {
            delete = delete.with_fence(guards, Vec::new());
        }
        let rules = self.rules.clone();
        let rules =
            rules.ok_or_else(|| MigrationError::failed("the import rules were not read"))?;
        let copies = OtherCopiesOperation::new(&key, &row.version, rules);
        self.step = CleanStep::Delete(key);
        Ok(Next::Call(IoCall::child(GuardedDeleteOperation::new(
            copies, delete,
        ))))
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
        outcome: Result<Option<DeleteObjectResult>, DeleteObjectError>,
    ) -> Turn<Cleaned> {
        let deleted = match outcome {
            Ok(Some(_)) => true,
            Err(DeleteObjectError::NoSuchVersion) => false,
            // Another place for the bytes was recorded after the first lookup.
            Ok(None) => {
                self.cleaned.kept += 1;
                return self.handled_row(&key);
            }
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

/// Whether this node records another place for a version's bytes: a copy registered elsewhere,
/// the file it was imported from, another version of its key with the same content, or an import
/// row naming it for another file. It asks no storage; one it cannot judge counts as recorded.
#[derive(Debug, PartialEq)]
struct OtherCopiesOperation {
    key: VersionKey,
    location: Option<BlobLocationKey>,
    hash: Option<[u8; 32]>,
    /// The storage and path the version was imported from.
    origin: Option<(Ulid, String)>,
    own: Option<BackendLocation>,
    rules: Vec<BackendImport>,
    versions: Option<PrefixPages>,
    /// Import rows to scan for the version's files, each with the row of its broken file.
    scans: VecDeque<(Key, Option<Key>)>,
    files: Option<(PrefixPages, Option<Key>)>,
    step: CopiesStep,
}

#[derive(Debug, PartialEq)]
enum CopiesStep {
    Location,
    Managed,
    Linked,
    Versions,
    Layouts,
    Files,
}

impl Operation for OtherCopiesOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        let (Some(location), Some(_)) = (self.location.as_ref(), self.hash) else {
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
                // The file the version was imported from may still hold its bytes.
                let origin = self.origin.as_ref();
                if origin.is_some_and(|origin| !self.own_file(origin)) {
                    return Ok(Next::Done(true));
                }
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
                let place = (self.key.bucket.as_str(), self.key.key.as_str());
                let ids = [self.key.version_id];
                let copies = SecondCopiesOperation::for_rules(&self.rules, place, &ids)?;
                self.step = CopiesStep::Linked;
                Ok(Next::Call(IoCall::child(copies)))
            }
            CopiesStep::Linked => {
                let copies = result.child::<Vec<SecondCopy>, ImportRowsError>()??;
                if copies.iter().any(|(file, ..)| self.other(file)) {
                    return Ok(Next::Done(true));
                }
                let prefix = VersionKey::object_prefix(&self.key.bucket, &self.key.key)?;
                let pages = PrefixPages::new(BLOB_VERSIONS_KEYSPACE, prefix, VERSION_PAGE);
                let call = pages.call();
                (self.versions, self.step) = (Some(pages), CopiesStep::Versions);
                Ok(Next::Call(call))
            }
            CopiesStep::Versions => self.versions_read(result),
            CopiesStep::Layouts => self.layouts_read(result),
            CopiesStep::Files => self.files_read(result),
        }
    }
}

impl OtherCopiesOperation {
    fn new(key: &VersionKey, version: &BlobVersion, rules: Vec<BackendImport>) -> Self {
        let origin = match &version.origin {
            Some(VersionOrigin::Storage {
                backend_id, key, ..
            }) => Some((*backend_id, key.clone())),
            _ => None,
        };
        Self {
            key: key.clone(),
            location: version.location_key(),
            hash: version.blob_hash().copied(),
            origin,
            own: None,
            rules,
            versions: None,
            scans: VecDeque::new(),
            files: None,
            step: CopiesStep::Location,
        }
    }

    /// Stops at the first other version of the key with the same content; the rows of a page are
    /// not kept past it.
    fn versions_read(&mut self, result: IoResult) -> Turn<bool> {
        let pages = self.versions.as_mut();
        let pages = pages.ok_or_else(|| MigrationError::failed("the versions were not paged"))?;
        let rows = pages.take(result)?;
        let next = (!pages.done()).then(|| pages.call());
        for (row, value) in rows {
            let id = VersionKey::from_bytes(row.as_ref())?;
            if id.key != self.key.key || id.version_id == self.key.version_id {
                continue;
            }
            let version = BlobVersion::from_bytes(value.as_ref())?;
            if version.blob_hash().copied() == self.hash {
                return Ok(Next::Done(true));
            }
        }
        match next {
            Some(call) => Ok(Next::Call(call)),
            None => self.read_layouts(),
        }
    }

    /// Reads the mapping and the earlier patterns of each rule of the bucket, as discovery may
    /// give any of them a file of the key.
    fn read_layouts(&mut self) -> Turn<bool> {
        if self.rules.is_empty() {
            return Ok(Next::Done(false));
        }
        let reads = (self.rules.iter())
            .flat_map(|rule| {
                let patterns = (IMPORT_PATTERN_KEYSPACE, object_prefix(rule.import_id));
                [(IMPORT_DISCOVERY_KEYSPACE, rule.key()), patterns]
            })
            .collect();
        self.step = CopiesStep::Layouts;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Plans scans of the import rows under the paths a rule gives the key's files: its imported
    /// file and what its write patterns name. A mapping that may move them keeps the version.
    fn layouts_read(&mut self, result: IoResult) -> Turn<bool> {
        let values = result.values()?;
        if values.len() != 2 * self.rules.len() {
            return Err(MigrationError::failed("an import layout was not read"));
        }
        let (key, id) = (self.key.key.as_str(), self.key.version_id);
        let (pairs, _) = values.as_chunks::<2>();
        for (rule, stored) in self.rules.iter().zip(pairs) {
            // An upload's path drops the rule's key prefix; discovery names a key without it.
            let rests: Vec<&str> = [key.strip_prefix(&rule.key_prefix), Some(key)]
                .into_iter()
                .flatten()
                .collect();
            let mapping = stored[0].as_deref().map(DiscoveryRules::from_bytes);
            let mapping = mapping.transpose()?.unwrap_or_default().rules;
            let mapped = |rest: &&str| mapping.iter().any(|item| rest.starts_with(&item.folder));
            if rests.iter().any(mapped) {
                return Ok(Next::Done(true));
            }
            let imported =
                |rest: &&str| (format!("{}{rest}", rule.backend_prefix), rule.backend_id);
            let mut paths: Vec<_> = rests.iter().map(imported).collect();
            let earlier = read_patterns(stored[1].as_deref())?;
            for write_pattern in std::iter::once(rule.write_pattern.clone()).chain(earlier) {
                let written = BackendImport {
                    write_pattern,
                    key_prefix: String::new(),
                    ..rule.clone()
                };
                for rest in &rests {
                    if let Some(path) = written.plain_path(rest, id) {
                        paths.push((path, rule.backend_id));
                    }
                }
            }
            for (path, backend) in paths {
                let prefix = object_key(rule.import_id, &path);
                let own = (self.own.as_ref())
                    .filter(|own| own.backend == BackendRef::Group(backend))
                    .map(|own| object_key(rule.import_id, &own.backend_path));
                let covered = (self.scans.iter())
                    .any(|(from, mine)| prefix.starts_with(from) && *mine == own);
                if !covered {
                    self.scans.push_back((prefix, own));
                }
            }
        }
        self.next_scan()
    }

    fn next_scan(&mut self) -> Turn<bool> {
        let Some((prefix, own)) = self.scans.pop_front() else {
            return Ok(Next::Done(false));
        };
        let pages = PrefixPages::new(IMPORTED_OBJECT_KEYSPACE, prefix, VERSION_PAGE);
        let call = pages.call();
        (self.files, self.step) = (Some((pages, own)), CopiesStep::Files);
        Ok(Next::Call(call))
    }

    /// Keeps the version when an import row names it for a file other than its broken one.
    fn files_read(&mut self, result: IoResult) -> Turn<bool> {
        let files = self.files.as_mut();
        let files = files.ok_or_else(|| MigrationError::failed("the files were not paged"))?;
        let rows = files.0.take(result)?;
        let next = (!files.0.done()).then(|| files.0.call());
        let own = files.1.clone();
        for (row, value) in rows {
            let record = ImportedObject::from_bytes(value.as_ref())?;
            if record.version_id == self.key.version_id && own.as_ref() != Some(&row) {
                return Ok(Next::Done(true));
            }
        }
        match next {
            Some(call) => Ok(Next::Call(call)),
            None => self.next_scan(),
        }
    }

    fn other(&self, location: &BackendLocation) -> bool {
        (self.own.as_ref()).is_none_or(|own| !location.same_object(own))
    }

    /// Whether the import origin is the object the location row names; without that row it may
    /// be another file.
    fn own_file(&self, (backend_id, path): &(Ulid, String)) -> bool {
        (self.own.as_ref()).is_some_and(|own| {
            own.backend == BackendRef::Group(*backend_id) && own.backend_path == *path
        })
    }
}

/// Looks for another place of a version's bytes again and deletes the version in one write
/// transaction, so a place an import records meanwhile is either seen or fails the commit.
/// Its output is `None` when such a place is recorded, and nothing is deleted then.
#[derive(Debug, PartialEq)]
struct GuardedDeleteOperation {
    copies: OtherCopiesOperation,
    delete: DeleteObjectOperation,
    deleting: bool,
}

impl Operation for GuardedDeleteOperation {
    type Output = Option<DeleteObjectResult>;
    type Error = DeleteObjectError;

    fn first(&mut self) -> DeleteTurn {
        let turn = self.copies.first().map_err(lookup_failed)?;
        self.looked(turn)
    }

    fn next(&mut self, result: IoResult) -> DeleteTurn {
        if self.deleting {
            return Ok(with_result(self.delete.next(result)?));
        }
        let turn = self.copies.next(result).map_err(lookup_failed)?;
        self.looked(turn)
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.delete.abort()
    }

    fn rolled_back(&mut self) {
        self.delete.rolled_back();
    }

    fn stamp(&mut self, now_ms: u64) {
        self.delete.stamp(now_ms);
    }

    fn seed(&mut self, entropy: u128) {
        self.delete.seed(entropy);
    }
}

impl GuardedDeleteOperation {
    fn new(copies: OtherCopiesOperation, delete: DeleteObjectOperation) -> Self {
        Self {
            copies,
            delete,
            deleting: false,
        }
    }

    /// Starts the delete once the lookup recorded no other place.
    fn looked(&mut self, turn: Next<bool>) -> DeleteTurn {
        match turn {
            Next::Call(call) => Ok(Next::Call(call)),
            Next::Done(true) => Ok(Next::Done(None)),
            Next::Done(false) => {
                self.deleting = true;
                Ok(with_result(self.delete.first()?))
            }
            Next::Wait | Next::Then { .. } => Err(DeleteObjectError::InvalidOperationState),
        }
    }
}

/// The delete's turn with its result as the guarded delete's output, keeping its later calls.
fn with_result(turn: Next<DeleteObjectResult>) -> Next<Option<DeleteObjectResult>> {
    match turn {
        Next::Call(call) => Next::Call(call),
        Next::Wait => Next::Wait,
        Next::Done(output) => Next::Done(Some(output)),
        Next::Then { output, calls } => Next::Then {
            output: Some(output),
            calls,
        },
    }
}

/// A lookup that fails fails the delete, so the version stays.
fn lookup_failed(error: MigrationError) -> DeleteObjectError {
    StorageError::ReadError(error.to_string()).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::BlobError;
    use aruna_core::keyspaces::BUCKET_RELEASE_KEYSPACE;
    use aruna_core::structs::checksum::HASH_BLAKE3;
    use aruna_core::structs::storage::blob::{BackendRef, ManagedCopyState};
    use aruna_core::structs::storage::broken::BrokenReason;
    use aruna_core::structs::storage::discovery::DiscoveryRule;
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

    /// A cleaner whose copy is still broken for `reason` and that now looks for another copy
    /// under the bucket's import rules.
    fn copies_asked(reason: BrokenReason) -> (CleanBrokenOperation, VersionKey) {
        let (mut clean, key) = rechecking(reason);
        let broken = Ok(CheckOutcome::Broken(reason));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        let rules = ListImportsOperation::new(template().group_id);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(rules))));
        let mut other = import_rule();
        other.bucket = "other".to_string();
        let rules = vec![import_rule(), other];
        let turn = clean.next(answer::<_, ImportRuleError>(Ok(rules)));
        // Only the rules of the cleaned bucket reach the lookup.
        let version = broken_row(reason).version;
        let copies = OtherCopiesOperation::new(&key, &version, vec![import_rule()]);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(copies))));
        (clean, key)
    }

    /// A cleaner whose copy is still broken, has no other copy and now checks the releases.
    fn pin_checking(reason: BrokenReason) -> (CleanBrokenOperation, VersionKey) {
        let (mut clean, key) = copies_asked(reason);
        let turn = clean.next(answer::<_, MigrationError>(Ok(false)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = clean.next(answer::<_, GetBucketError>(Ok(bucket())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        (clean, key)
    }

    /// The path of a file an import wrote as version `seed`, named with that version's id.
    fn tagged(seed: u8) -> String {
        format!("raw/x.txt~{}", Ulid::from_bytes([seed; 16]))
    }

    /// A linked file at `path` on the storage of the import rule.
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

    /// A version with the content `hash` on the import rule's storage, imported from `origin`.
    fn linked_version(hash: u8, origin: Option<&str>) -> BlobVersion {
        let mut version = BlobVersion::materialized(
            [hash; 32],
            BackendRef::Group(import_rule().backend_id),
            EncodingClass::Raw,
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

    /// A copy lookup of `version` 7 of the key, answered with `own` as the object its location
    /// row names.
    fn looking(
        version: &BlobVersion,
        own: Option<&BackendLocation>,
    ) -> (OtherCopiesOperation, Turn<bool>) {
        let mut copies = OtherCopiesOperation::new(&version_key(7), version, vec![import_rule()]);
        assert!(matches!(copies.first(), Ok(Next::Call(IoCall::Read(_)))));
        let own = own.map(|own| Value::from(own.to_bytes().unwrap()));
        let turn = copies.next(IoResult::Values(vec![own]));
        (copies, turn)
    }

    /// Answers the page of the version's local registrations at `places`.
    fn managed(copies: &mut OtherCopiesOperation, places: Vec<BackendLocation>) -> Turn<bool> {
        copies.next(registered(places))
    }

    /// The page of the version's local registrations at `places`.
    fn registered(places: Vec<BackendLocation>) -> IoResult {
        let key = version_key(7);
        let node = iroh::SecretKey::from_bytes(&[6; 32]).public();
        let rows = (places.into_iter())
            .map(|place| {
                let state = ManagedCopyState::Registered;
                let record = ManagedCopyRecord::new(key.clone(), node, place, Vec::new(), 1, state);
                let record = record.unwrap();
                let row = record.key().to_bytes().unwrap();
                (Key::from(row), Value::from(record.to_bytes().unwrap()))
            })
            .collect();
        IoResult::Page { rows, next: None }
    }

    /// Answers the linked copy lookup with `files` registered for the version.
    fn linked(copies: &mut OtherCopiesOperation, files: Vec<BackendLocation>) -> Turn<bool> {
        let prefix = VersionKey::object_prefix("bucket", "genes/a.faa").unwrap();
        let found: Vec<SecondCopy> = (files.into_iter())
            .map(|file| {
                let path = file.backend_path.as_bytes();
                let index = [&import_rule().import_id.to_bytes()[..], &prefix[..], path].concat();
                (file, Key::from(index), Ulid::from_bytes([7; 16]))
            })
            .collect();
        copies.next(answer::<_, ImportRowsError>(Ok(found)))
    }

    /// Answers a page of the key's `versions`, with `next` when more follow.
    fn paged(
        copies: &mut OtherCopiesOperation,
        versions: Vec<(u8, BlobVersion)>,
        next: Option<Key>,
    ) -> Turn<bool> {
        let rows: Vec<(Key, Value)> = (versions.into_iter())
            .map(|(seed, version)| {
                let row = version_key(seed).to_bytes().unwrap();
                (Key::from(row), Value::from(version.to_bytes().unwrap()))
            })
            .collect();
        copies.next(IoResult::Page { rows, next })
    }

    /// Answers the layout read of the import rule, with `mapping` as its discovery rule.
    fn layouts(copies: &mut OtherCopiesOperation, mapping: Option<DiscoveryRule>) -> Turn<bool> {
        let mapping = mapping.map(|rule| DiscoveryRules { rules: vec![rule] });
        let mapping = mapping.map(|rules| Value::from(rules.to_bytes().unwrap()));
        copies.next(IoResult::Values(vec![mapping, None]))
    }

    /// Answers a page of the import rule's rows: each of `files` names version 7 of the key.
    fn imported(copies: &mut OtherCopiesOperation, files: Vec<&str>) -> Turn<bool> {
        let id = Ulid::from_bytes([7; 16]);
        let rows = (files.into_iter())
            .map(|path| {
                let row = ImportedObject::written(id, "genes/a.faa".to_string(), 4, None);
                let key = object_key(import_rule().import_id, path);
                (key, Value::from(row.to_bytes().unwrap()))
            })
            .collect();
        copies.next(IoResult::Page { rows, next: None })
    }

    /// The first page of the import rule's rows under `path`.
    fn scan(path: &str) -> IoCall {
        let prefix = object_key(import_rule().import_id, path);
        PrefixPages::new(IMPORTED_OBJECT_KEYSPACE, prefix, VERSION_PAGE).call()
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
    fn budget_returns_cursor() {
        // The first request handles one row and is out of time; the next one handles the rest.
        let row = Value::from(broken_row(BrokenReason::MissingBlob).to_bytes().unwrap());
        let second = VersionKey::new("bucket", "genes/b.faa", Ulid::from_bytes([8; 16]));
        let all: Vec<(Key, Value)> = [version_key(7), second]
            .iter()
            .map(|key| (Key::from(key.to_bytes().unwrap()), row.clone()))
            .collect();
        let healthy = || answer::<_, CheckVersionError>(Ok(CheckOutcome::Healthy));
        let mut clean = cleaner(10, 5);
        clean.stamp(1_000);
        clean.first().unwrap();
        let rows = all.clone();
        clean.next(IoResult::Page { rows, next: None }).unwrap();
        clean.next(answer::<(), AuthorizeError>(Ok(()))).unwrap();
        clean.next(role(Some(RealmNodeKind::Server))).unwrap();
        clean.stamp(1_000 + WORK_BUDGET_MS);
        let cursor = all[0].0.clone();
        let expected = Cleaned {
            healed: 1,
            next: Some(cursor.clone()),
            ..Cleaned::default()
        };
        assert_eq!(clean.next(healthy()), Ok(Next::Done(expected)));
        let mut rest = cleaner(10, 5);
        rest.after = Some(cursor.clone());
        assert!(matches!(
            rest.first(),
            Ok(Next::Call(IoCall::Page { after: Some(from), .. })) if from == cursor
        ));
        let rows = all[1..].to_vec();
        rest.next(IoResult::Page { rows, next: None }).unwrap();
        rest.next(answer::<(), AuthorizeError>(Ok(()))).unwrap();
        rest.next(role(Some(RealmNodeKind::Server))).unwrap();
        let expected = Cleaned {
            healed: 1,
            ..Cleaned::default()
        };
        assert_eq!(rest.next(healthy()), Ok(Next::Done(expected)));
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
        // Another recorded place may still hold the version's bytes, so nothing is deleted.
        let (mut clean, _) = copies_asked(BrokenReason::MissingBlob);
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        let found = answer::<_, MigrationError>(Ok(true));
        assert_eq!(clean.next(found), Ok(Next::Done(expected)));
    }

    #[test]
    fn failed_lookup_kept() {
        let (mut clean, _) = copies_asked(BrokenReason::MissingBlob);
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        let failed = answer::<bool, _>(Err(MigrationError::failed("a row could not be read")));
        assert_eq!(clean.next(failed), Ok(Next::Done(expected)));
    }

    #[test]
    fn origin_file_kept() {
        // The version was imported from a file other than the one its location row names.
        let own = location(&tagged(1), 1);
        let version = linked_version(4, Some(&tagged(2)));
        let (_, turn) = looking(&version, Some(&own));
        assert_eq!(turn, Ok(Next::Done(true)));
    }

    #[test]
    fn shared_import_kept() {
        // Two imported files with equal bytes share the older file's location, which is lost.
        // The newer version keeps its own origin file; the older keeps the newer version.
        let own = location(&tagged(1), 1);
        let older = linked_version(4, Some(&tagged(1)));
        let newer = linked_version(4, Some(&tagged(9)));
        let (_, turn) = looking(&newer, Some(&own));
        assert_eq!(turn, Ok(Next::Done(true)));
        let (mut copies, turn) = looking(&older, Some(&own));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let turn = managed(&mut copies, vec![own.clone()]);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = linked(&mut copies, vec![own.clone()]);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let found = paged(&mut copies, vec![(7, older), (9, newer)], None);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn same_path_kept() {
        // A path got other bytes and then the first bytes again; the newest upload is lost while
        // the first version still has the same content.
        let own = location("raw/x.txt", 7);
        let newest = linked_version(4, None);
        let (mut copies, _) = looking(&newest, Some(&own));
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        let versions = vec![(3, linked_version(4, None)), (5, linked_version(5, None))];
        let found = paged(&mut copies, versions, None);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn versions_paged() {
        // The next page is read when the first holds no other version with the same content.
        let own = location("raw/x.txt", 7);
        let version = linked_version(4, None);
        let (mut copies, _) = looking(&version, Some(&own));
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        let after = Key::from(version_key(7).to_bytes().unwrap());
        let turn = paged(&mut copies, vec![(7, version)], Some(after.clone()));
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { after: Some(from), .. })) if from == after
        ));
        let found = paged(&mut copies, vec![(9, linked_version(4, None))], None);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn nothing_recorded() {
        // Only the lost file's own registrations and import row, and a version with other bytes.
        let own = location("raw/genes/a.faa", 7);
        let version = linked_version(4, Some("raw/genes/a.faa"));
        let (mut copies, _) = looking(&version, Some(&own));
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, vec![own.clone()]).unwrap();
        let versions = vec![(7, version), (9, linked_version(5, None))];
        paged(&mut copies, versions, None).unwrap();
        // The written file's name extends the imported one, so one scan covers both.
        let turn = layouts(&mut copies, None);
        assert_eq!(turn, Ok(Next::Call(scan("raw/genes/a.faa"))));
        let found = imported(&mut copies, vec!["raw/genes/a.faa"]);
        assert_eq!(found, Ok(Next::Done(false)));
    }

    #[test]
    fn managed_copy_found() {
        // The version's own registration and one on another local storage.
        let own = location(&tagged(1), 1);
        let mut archived = own.clone();
        archived.backend = BackendRef::Node("archive".to_string());
        let version = linked_version(4, None);
        let (mut copies, _) = looking(&version, Some(&own));
        let found = managed(&mut copies, vec![own.clone(), archived]);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn linked_file_found() {
        // The import registered the lost file and a second file for the version.
        let own = location(&tagged(1), 1);
        let version = linked_version(4, None);
        let (mut copies, _) = looking(&version, Some(&own));
        let turn = managed(&mut copies, vec![own.clone()]);
        let place = ("bucket", "genes/a.faa");
        let ids = [Ulid::from_bytes([7; 16])];
        let lookup = SecondCopiesOperation::for_rules(&[import_rule()], place, &ids);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(lookup.unwrap()))));
        let second = location("raw/x.txt", 2);
        let found = linked(&mut copies, vec![own.clone(), second]);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn tagged_copy_kept() {
        // A run registered the file's bytes copied under the version's tag, without an index row.
        let own = location("raw/genes/a.faa", 7);
        let version = linked_version(4, Some("raw/genes/a.faa"));
        let (mut copies, _) = looking(&version, Some(&own));
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        let turn = paged(&mut copies, vec![(7, version)], None);
        let rule = import_rule();
        let reads = vec![
            (IMPORT_DISCOVERY_KEYSPACE, rule.key()),
            (IMPORT_PATTERN_KEYSPACE, object_prefix(rule.import_id)),
        ];
        assert_eq!(turn, Ok(Next::Call(IoCall::Read(reads))));
        layouts(&mut copies, None).unwrap();
        let copied = format!("raw/genes/a.faa~{}", Ulid::from_bytes([7; 16]));
        let found = imported(&mut copies, vec!["raw/genes/a.faa", copied.as_str()]);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn discovered_copy_kept() {
        // Discovery found a tagged copy and named its key without the rule's upload prefix.
        let own = location("raw/genes/a.faa", 7);
        let mut rule = import_rule();
        rule.key_prefix = "uploads/".to_string();
        let version = linked_version(4, Some("raw/genes/a.faa"));
        let mut copies = OtherCopiesOperation::new(&version_key(7), &version, vec![rule]);
        copies.first().unwrap();
        let row = Value::from(own.to_bytes().unwrap());
        copies.next(IoResult::Values(vec![Some(row)])).unwrap();
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        paged(&mut copies, vec![(7, version)], None).unwrap();
        let turn = layouts(&mut copies, None);
        assert_eq!(turn, Ok(Next::Call(scan("raw/genes/a.faa"))));
        let copied = format!("raw/genes/a.faa~{}", Ulid::from_bytes([7; 16]));
        let found = imported(&mut copies, vec!["raw/genes/a.faa", copied.as_str()]);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn moved_copy_kept() {
        // A move gave the version, kept in Aruna's layout, its file in a new linked folder.
        let own = location(&format!("aruna/{}", Ulid::from_bytes([1; 16])), 7);
        let mut rule = import_rule();
        rule.write_prefix = Some("linked/".to_string());
        let version = linked_version(4, None);
        let mut copies = OtherCopiesOperation::new(&version_key(7), &version, vec![rule]);
        copies.first().unwrap();
        let row = Value::from(own.to_bytes().unwrap());
        copies.next(IoResult::Values(vec![Some(row)])).unwrap();
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        paged(&mut copies, vec![(7, version)], None).unwrap();
        layouts(&mut copies, None).unwrap();
        let moved = format!("linked/genes/a.faa~{}", Ulid::from_bytes([7; 16]));
        let turn = imported(&mut copies, Vec::new());
        assert_eq!(turn, Ok(Next::Call(scan(&moved))));
        let found = imported(&mut copies, vec![moved.as_str()]);
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn mapped_folder_kept() {
        // A mapping may give the key's files another storage folder, so they are not looked for.
        let own = location("raw/genes/a.faa", 7);
        let version = linked_version(4, None);
        let (mut copies, _) = looking(&version, Some(&own));
        managed(&mut copies, vec![own.clone()]).unwrap();
        linked(&mut copies, Vec::new()).unwrap();
        paged(&mut copies, vec![(7, version)], None).unwrap();
        let mapping = DiscoveryRule {
            pattern: "fasta/{name}".to_string(),
            folder: "genes/".to_string(),
        };
        let found = layouts(&mut copies, Some(mapping));
        assert_eq!(found, Ok(Next::Done(true)));
    }

    #[test]
    fn removed_storage_deleted() {
        // A copy on a removed storage with nothing else recorded goes like a lost file.
        let (mut clean, key) = pin_checking(BrokenReason::StorageRemoved);
        let marker = Key::from(b"bucket".to_vec());
        let guards: ReleaseGuards = vec![(BUCKET_RELEASE_KEYSPACE, marker, None)];
        let turn = clean.next(answer::<_, PinnedError>(Ok(guards)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let deleted = DeleteObjectResult {
            version_id: key.version_id,
            delete_marker: false,
        };
        let turn = clean.next(answer::<_, DeleteObjectError>(Ok(Some(deleted))));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Delete(_)))));
        let expected = Cleaned {
            deleted: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(IoResult::Done), Ok(Next::Done(expected)));
    }

    #[test]
    fn pinned_version_kept() {
        let (mut clean, key) = pin_checking(BrokenReason::MissingBlob);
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
        let (mut clean, _) = pin_checking(BrokenReason::MissingBlob);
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
        let (mut clean, key) = pin_checking(BrokenReason::MissingBlob);
        let marker = Key::from(b"bucket".to_vec());
        let guards: ReleaseGuards = vec![(BUCKET_RELEASE_KEYSPACE, marker, None)];
        let turn = clean.next(answer::<_, PinnedError>(Ok(guards.clone())));
        let input = DeleteObjectInput {
            key: key.key.clone(),
            version_id: Some(key.version_id),
            ..template()
        };
        let version = broken_row(BrokenReason::MissingBlob).version;
        let delete = DeleteObjectOperation::new(input)
            .with_restrictions(None)
            .with_expected(version.clone())
            .with_fence(guards, Vec::new());
        let copies = OtherCopiesOperation::new(&key, &version, vec![import_rule()]);
        let guarded = GuardedDeleteOperation::new(copies, delete);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(guarded))));
        let refused = answer::<Option<DeleteObjectResult>, _>(Err(DeleteObjectError::FenceTaken));
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(refused), Ok(Next::Done(expected)));
    }

    #[test]
    fn late_copy_kept() {
        // The first lookup found no other place; an import registered a copy before the delete.
        let (mut clean, _) = pin_checking(BrokenReason::MissingBlob);
        let turn = clean.next(answer::<ReleaseGuards, PinnedError>(Ok(Vec::new())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        // The delete's transaction looks again, finds the registration and deletes nothing.
        let own = location(&tagged(1), 1);
        let mut archived = own.clone();
        archived.backend = BackendRef::Node("archive".to_string());
        let version = linked_version(4, None);
        let copies = OtherCopiesOperation::new(&version_key(7), &version, vec![import_rule()]);
        let delete = DeleteObjectOperation::new(template());
        let mut guarded = GuardedDeleteOperation::new(copies, delete);
        assert_eq!(guarded.transaction(), TransactionMode::Write);
        assert!(matches!(guarded.first(), Ok(Next::Call(IoCall::Read(_)))));
        let own_row = Value::from(own.to_bytes().unwrap());
        let turn = guarded.next(IoResult::Values(vec![Some(own_row)]));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let found = guarded.next(registered(vec![own, archived]));
        assert_eq!(found, Ok(Next::Done(None)));
        let kept = answer::<Option<DeleteObjectResult>, DeleteObjectError>(Ok(None));
        let expected = Cleaned {
            kept: 1,
            ..Cleaned::default()
        };
        assert_eq!(clean.next(kept), Ok(Next::Done(expected)));
    }

    #[test]
    fn unpinned_broken_deleted() {
        let (mut clean, key) = pin_checking(BrokenReason::MissingBlob);
        let marker = Key::from(b"bucket".to_vec());
        let guards: ReleaseGuards = vec![(BUCKET_RELEASE_KEYSPACE, marker, None)];
        let turn = clean.next(answer::<_, PinnedError>(Ok(guards)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let deleted = DeleteObjectResult {
            version_id: key.version_id,
            delete_marker: false,
        };
        let turn = clean.next(answer::<_, DeleteObjectError>(Ok(Some(deleted))));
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
