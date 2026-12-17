//! Deletes the broken versions a storage check recorded, each only while its record is unchanged.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::BROKEN_VERSION_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{VersionKey, object_permission_path};
use aruna_core::structs::storage::broken::BrokenVersion;
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;

use crate::blob::migration::broken::{broken_page, broken_rows};
use crate::blob::migration::shared::MigrationError;
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};

type Turn<T> = Result<Next<T>, MigrationError>;

/// What one cleanup request did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Cleaned {
    pub deleted: u64,
    /// Recorded versions that changed since the check, or whose delete failed; their rows stay.
    pub kept: u64,
    /// Recorded versions the caller may not delete; their rows stay.
    pub denied: u64,
    /// The key the next request starts after; `None` after the last page.
    pub next: Option<Key>,
    /// The scan budget ran out before one row the caller may delete was found.
    pub exhausted: bool,
}

/// Deletes up to `limit` recorded broken versions after `after`, authorized for `auth` per path,
/// each only while its record is still the recorded one. At most `scan` rows are read;
/// denied rows do not count toward `limit` and never name `next`.
#[derive(Debug, PartialEq)]
pub struct CleanBrokenOperation {
    scope: CleanScope,
    auth: AuthContext,
    after: Option<Key>,
    limit: usize,
    scan: usize,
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
                Ok(()) => self.delete(key, row),
                Err(AuthorizeError::PermissionDenied | AuthorizeError::Policy(_)) => {
                    self.cleaned.denied += 1;
                    self.next_row()
                }
                Err(error) => Err(MigrationError::failed(error)),
            },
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

    fn delete(&mut self, key: VersionKey, row: BrokenVersion) -> Turn<Cleaned> {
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
        let delete = DeleteObjectOperation::new(input)
            .with_restrictions(scope.restrictions.clone())
            .with_expected(row.version);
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
}
