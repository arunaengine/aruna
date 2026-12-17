//! Deletes the broken versions a storage check recorded, each only while its copy is still
//! broken, its record is unchanged and no release pins it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::BROKEN_VERSION_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, VersionKey, object_permission_path};
use aruna_core::structs::storage::broken::BrokenVersion;
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;

use crate::blob::migration::broken::{broken_page, broken_rows};
use crate::blob::migration::check::{CheckOutcome, CheckVersionError, CheckVersionOperation};
use crate::blob::migration::shared::MigrationError;
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use crate::transfer::pinned::{PinnedError, RefusePinnedOperation, ReleaseGuards};
use crate::transfer::release::BucketScope;

type Turn<T> = Result<Next<T>, MigrationError>;

/// What one cleanup request did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Cleaned {
    pub deleted: u64,
    /// Recorded versions that changed since the check, that a release pins, whose storage could
    /// not answer again, or whose delete failed; their rows stay.
    pub kept: u64,
    /// The kept versions a release pins.
    pub pinned: u64,
    /// Recorded versions whose copy can be read again; their rows are cleared.
    pub healed: u64,
    /// Recorded versions the caller may not delete; their rows stay.
    pub denied: u64,
    /// The key the next request starts after; `None` after the last page.
    pub next: Option<Key>,
    /// The scan budget ran out before one row the caller may delete was found.
    pub exhausted: bool,
}

/// Deletes up to `limit` recorded broken versions after `after`, authorized for `auth` per path,
/// each only while its record is still the recorded one, its copy is still broken and no release
/// pins it. At most `scan` rows are read; denied rows do not count toward `limit` nor name `next`.
#[derive(Debug, PartialEq)]
pub struct CleanBrokenOperation {
    scope: CleanScope,
    auth: AuthContext,
    after: Option<Key>,
    limit: usize,
    scan: usize,
    now_ms: u64,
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
    /// Checks the copy again as the storage check does; the check writes or clears its row.
    Recheck(VersionKey, BrokenVersion),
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
            CleanStep::Recheck(key, row) => self.rechecked(key, row, result.child()?),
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
        let check = CheckVersionOperation::new(key.clone(), self.now_ms);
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
            Ok(CheckOutcome::Broken(_)) => return self.check_pins(key, row),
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

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::BlobError;
    use aruna_core::keyspaces::BUCKET_RELEASE_KEYSPACE;
    use aruna_core::structs::storage::blob::{BackendRef, BlobVersion};
    use aruna_core::structs::storage::broken::BrokenReason;
    use aruna_core::structs::storage::format::{Compression, EncodingClass};
    use aruna_core::types::Value;
    use std::fmt::Debug;
    use std::time::SystemTime;
    use ulid::Ulid;

    fn empty_page() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    fn cleaner(limit: usize, scan: usize) -> CleanBrokenOperation {
        let realm_id = RealmId::from_bytes([3; 32]);
        let user_id = UserId::local(Ulid::from_bytes([4; 16]), realm_id);
        let template = DeleteObjectInput {
            bucket: "bucket".to_string(),
            key: String::new(),
            version_id: None,
            group_id: Ulid::from_bytes([5; 16]),
            realm_id,
            node_id: iroh::SecretKey::from_bytes(&[6; 32]).public(),
            deleted_by: user_id,
        };
        let auth = AuthContext {
            user_id,
            realm_id,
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

    /// A cleaner that read one recorded row, may delete it and now checks its copy again.
    fn rechecking(reason: BrokenReason) -> (CleanBrokenOperation, VersionKey) {
        let mut clean = cleaner(10, 5);
        let key = VersionKey::new("bucket", "genes/a.faa", Ulid::from_bytes([7; 16]));
        let version = BlobVersion::materialized(
            [4; 32],
            BackendRef::node_default(),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        let row = BrokenVersion {
            reason,
            version,
            found_at_ms: 1,
        };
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
    fn pinned_version_kept() {
        let (mut clean, key) = rechecking(BrokenReason::MissingBlob);
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = clean.next(answer::<_, GetBucketError>(Ok(bucket())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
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
    fn unpinned_broken_deleted() {
        let (mut clean, key) = rechecking(BrokenReason::MissingBlob);
        let broken = Ok(CheckOutcome::Broken(BrokenReason::MissingBlob));
        let turn = clean.next(answer::<_, CheckVersionError>(broken));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = clean.next(answer::<_, GetBucketError>(Ok(bucket())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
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
