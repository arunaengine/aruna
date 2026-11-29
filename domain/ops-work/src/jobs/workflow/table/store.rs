//! The pieces every write of a table job finish shares: the caller and table it acts in, the
//! plan of its writes, and the create-only store of one object, replayed when the bytes match.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::BlobEvent;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::query::{GrantOwner, QueryGrant};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::table_bucket::{TableClass, TableWrite};
use aruna_core::structs::storage::table_job::FinishError;
use aruna_ops_data::replication::live_queue::{CompletePutInput, CompletePutOperation};
use aruna_ops_data::s3::bucket::commit::TableScope;
use aruna_ops_data::s3::object::get::{
    GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult,
};
use aruna_ops_data::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::placement::policy::gate::GateContext;
use bytes::Bytes;
use tracing::warn;
use ulid::Ulid;

pub(super) fn retry(error: impl std::fmt::Display) -> FinishError {
    FinishError::Retry(error.to_string())
}

pub(super) fn refused(reason: impl Into<String>) -> FinishError {
    FinishError::Refused(reason.into())
}

/// A denial by role or policy is the caller's to fix; unreadable policy state and storage
/// faults may clear.
pub(super) fn authorize_error(error: AuthorizeError) -> FinishError {
    match error {
        AuthorizeError::PermissionDenied
        | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }) => {
            refused(error.to_string())
        }
        AuthorizeError::Policy(PolicyEnforcementError::Unavailable(_))
        | AuthorizeError::Storage(_)
        | AuthorizeError::CheckFailed(_) => retry(error),
    }
}

/// An object that is gone, denied or governed refuses the commit for good; any other failure,
/// such as storage or every holder being unreachable, may clear on a later pass.
pub(super) fn read_failure(error: GetObjectError, (bucket, key): (&str, &str)) -> FinishError {
    let lasting = matches!(
        error,
        GetObjectError::NoSuchKey
            | GetObjectError::NoSuchVersion
            | GetObjectError::DeleteMarker
            | GetObjectError::InvalidRange
            | GetObjectError::HolderAccessDenied
            | GetObjectError::GovernedUnavailable
            | GetObjectError::ReferenceChecksumMismatch
            | GetObjectError::HistoricalReferenceUnavailable
            | GetObjectError::ReferenceAdvanceExhausted
    );
    let message = format!("{bucket}/{key} is not readable: {error}");
    match lasting {
        true => refused(message),
        false => retry(message),
    }
}

/// Who a finish acts as and where: the job's caller, on this node, in the table's bucket.
#[derive(Clone, Debug, PartialEq)]
pub struct FinishScope {
    pub ids: (RealmId, NodeId),
    pub auth: AuthContext,
    pub table: BucketInfo,
    pub bucket: String,
    pub incarnation: u128,
}

impl FinishScope {
    pub(super) fn authorize(
        &self,
        (group, bucket, key): (Ulid, &str, &str),
        write: bool,
    ) -> IoCall {
        let (realm, node) = self.ids;
        let path = object_permission_path(realm, group, node, bucket, key);
        let permission = match write {
            true => Permission::WRITE,
            false => Permission::READ,
        };
        let extras = PolicyRequestExtras::rest();
        IoCall::child(AuthorizeOperation::new(
            realm,
            &self.auth,
            &path,
            &permission,
            extras,
        ))
    }

    /// Reads the exact `version` of `key`, the job's restrictions applied.
    pub(super) fn read(
        &self,
        (group, bucket, key): (Ulid, &str, &str),
        version: Option<Ulid>,
    ) -> IoCall {
        let (realm_id, node_id) = self.ids;
        let get = GetObjectOperation::new(GetObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: version,
            range: None,
            group_id: group,
            user_identity: self.auth.user_id,
            realm_id,
            node_id,
        });
        IoCall::child(get.with_restrictions(self.auth.path_restrictions.clone()))
    }
}

/// Reads a stream to its end.
pub(super) fn collect(read: GetObjectResult) -> IoCall {
    Effect::blob(BlobEffect::CollectStream {
        blob: read.blob,
        limit: None,
    })
    .into()
}

pub(super) fn collected(result: IoResult) -> Result<Vec<u8>, FinishError> {
    match result.blob()? {
        BlobEvent::StreamCollected { bytes: Ok(bytes) } => Ok(bytes),
        BlobEvent::StreamCollected { bytes: Err(reason) } => Err(retry(reason)),
        other => Err(retry(format!("unexpected blob answer {other:?}"))),
    }
}

/// The quota, routing and placement gate every write of one finish shares.
#[derive(Clone, Debug, PartialEq)]
pub struct PutPlan {
    pub(super) quota: Option<u64>,
    pub(super) routing: RoutingSnapshot,
    pub(super) gate: Option<GateContext>,
}

impl PutPlan {
    /// The catalog write of `body` to `key` of the table bucket; files written once add
    /// `create_only`, while the pointer is replaced in place.
    pub(super) fn put(
        &self,
        scope: &FinishScope,
        key: &str,
        body: Body,
        size: u64,
    ) -> PutObjectOperation {
        let (realm_id, node_id) = scope.ids;
        let mut put = PutObjectOperation::new(PutObjectConfig {
            user_id: scope.auth.user_id,
            group_id: scope.table.group_id,
            realm_id,
            node_id,
            request: PutObjectInput {
                bucket: scope.bucket.clone(),
                key: key.to_string(),
                content_length: Some(size),
                body: Some(body),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: self.quota,
            routing: self.routing.clone(),
        })
        .with_restrictions(scope.auth.path_restrictions.clone())
        .with_table(TableWrite {
            class: TableClass::CatalogControl,
            incarnation: scope.incarnation,
        });
        if let Some(gate) = self.gate.clone() {
            put = put.with_gate(gate);
        }
        put
    }
}

pub(super) type Body = BackendStream<Result<Bytes, StreamError>>;

#[derive(Debug, PartialEq)]
enum StoreStep {
    Put,
    Complete(PutObjectResult),
}

/// Stores one object create-only and records it like every write; the same bytes stored before
/// answer that version, so a retried finish replays its copies.
#[derive(Debug, PartialEq)]
pub struct StoreObjectOperation {
    scope: FinishScope,
    key: String,
    put: Option<PutObjectOperation>,
    step: StoreStep,
}

impl StoreObjectOperation {
    pub(super) fn new(
        scope: &FinishScope,
        plan: &PutPlan,
        key: &str,
        (body, size): (Body, u64),
    ) -> Self {
        Self {
            put: Some(plan.put(scope, key, body, size).create_only()),
            scope: scope.clone(),
            key: key.to_string(),
            step: StoreStep::Put,
        }
    }

    pub(super) fn bytes(scope: &FinishScope, plan: &PutPlan, key: &str, bytes: Vec<u8>) -> Self {
        let size = bytes.len() as u64;
        Self::new(
            scope,
            plan,
            key,
            (BackendStream::once(Bytes::from(bytes)), size),
        )
    }
}

impl Operation for StoreObjectOperation {
    type Output = PutObjectResult;
    type Error = FinishError;

    fn first(&mut self) -> Result<Next<PutObjectResult>, FinishError> {
        let put = self
            .put
            .take()
            .ok_or_else(|| retry("the write already ran"))?;
        Ok(Next::Call(IoCall::child(put)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PutObjectResult>, FinishError> {
        match std::mem::replace(&mut self.step, StoreStep::Put) {
            StoreStep::Put => {
                let stored = match result.child::<PutObjectResult, PutObjectError>()? {
                    Ok(stored) => stored,
                    // The first store of these bytes recorded them; a replay records nothing.
                    Err(PutObjectError::SameObject(stored)) => return Ok(Next::Done(*stored)),
                    Err(PutObjectError::ObjectExists) => {
                        return Err(refused(format!("{} holds other bytes", self.key)));
                    }
                    Err(error) => return Err(retry(error)),
                };
                let complete = complete_call(&self.scope, &self.key, &stored);
                self.step = StoreStep::Complete(stored);
                Ok(Next::Call(complete))
            }
            StoreStep::Complete(stored) => {
                let completed = result.child::<(), aruna_core::calls::IoError>()?;
                if let Err(error) = completed {
                    warn!(key = %self.key, %error, "A table file write was not recorded");
                }
                Ok(Next::Done(stored))
            }
        }
    }
}

/// Records a stored write of `key` like every write, with its events, usage and replication.
pub(super) fn complete_call(scope: &FinishScope, key: &str, stored: &PutObjectResult) -> IoCall {
    let (realm_id, node_id) = scope.ids;
    IoCall::child(CompletePutOperation::new(CompletePutInput {
        realm_id,
        node_id,
        auth: scope.auth.clone(),
        group_id: scope.table.group_id,
        bucket: scope.bucket.clone(),
        key: key.to_string(),
        version_id: stored.version_id,
        size_bytes: stored.location.blob_size,
    }))
}

impl FinishScope {
    /// The table as a catalog change sees it, its worker reads acting for `owner`.
    pub(super) fn table_scope(&self, owner: GrantOwner) -> TableScope {
        TableScope {
            bucket: self.bucket.clone(),
            info: self.table.clone(),
            incarnation: self.incarnation,
            auth: self.auth.clone(),
            owner,
        }
    }
}

/// The job caller's worker read of the folder `root` of the table, rechecked on every request.
pub(super) fn table_read(
    scope: &FinishScope,
    root: &str,
    owner: GrantOwner,
    now_ms: u64,
) -> QueryGrant {
    scope.table_scope(owner).grant(root, now_ms)
}
