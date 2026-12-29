//! Searches buckets across nodes and drops hits the caller may not see by realm or group.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BUCKET_CREATION_KEYSPACE, BUCKET_METADATA_KEYSPACE, DISTRIBUTION_KEYSPACE, GROUP_KEYSPACE,
    S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::search::BucketSearchHit;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::group::Group;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BucketInfo, bucket_permission_path, incarnation, object_permission_path,
};
use aruna_core::structs::storage::bucket_metadata::StoredMetadata;
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::types::{GroupId, Key, Value};
use thiserror::Error;

use aruna_core::request_policy::PolicyRequestExtras;
use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};
use aruna_ops_identity::auth::error::PolicyEnforcementError;

#[derive(Clone, Debug, PartialEq)]
pub struct SearchBucketsInput {
    pub auth: AuthContext,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub query: String,
    /// Admits a bucket by READ on this key or key prefix inside it instead of on its root. The
    /// empty prefix takes both: a role on `bucket/**` does not name the bucket itself.
    pub key: Option<String>,
    /// An MCP tool's policy context, operation and parameters, whose policies must also allow
    /// each hit on each node before members merge; it only adds to the mandatory read check.
    pub extras: Option<PolicyRequestExtras>,
    pub limit: usize,
    /// Keeps only the buckets of this group.
    pub group_id: Option<GroupId>,
    /// Resumes the raw bucket scan after this key so a filtering caller can fill
    /// one page across several drives.
    pub start_after: Option<Key>,
    /// Keeps only buckets whose metadata marks them as a database, with that metadata.
    pub database: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchBucketsOutput {
    pub hits: Vec<BucketSearchHit>,
    /// Scan position after the last decided bucket, or `None` once the keyspace
    /// is exhausted.
    pub next_start_after: Option<Key>,
    /// Number of raw bucket rows consumed while producing this page.
    pub scanned_rows: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum SearchBucketsError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Policy(#[from] PolicyEnforcementError),
    #[error("bucket search scan budget exhausted")]
    Unavailable,
    #[error("bucket search position is not valid here")]
    Position,
    #[error("bucket search policy context is not an MCP tool's")]
    Extras,
}

impl From<IoError> for SearchBucketsError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

#[derive(Debug, PartialEq)]
pub struct SearchBucketsOperation {
    input: SearchBucketsInput,
    state: SearchBucketsState,
    candidates: VecDeque<BucketCandidate>,
    current: Option<BucketCandidate>,
    /// A readable hit of a database search, waiting for its metadata.
    pending: Option<BucketSearchHit>,
    hits: Vec<BucketSearchHit>,
    next_start_after: Option<Key>,
    last_decided: Option<Key>,
    max_scan_rows: usize,
    scanned_rows: usize,
}

#[derive(Clone, Debug, PartialEq)]
enum SearchBucketsState {
    ScanBuckets,
    CheckPermission,
    CheckBelow,
    ReadGroup,
    ReadMetadata,
}

#[derive(Clone, Debug, PartialEq)]
struct BucketCandidate {
    bucket: String,
    info: BucketInfo,
    /// Found by READ on the files below it only, so nothing but its name and place is shown.
    files_only: bool,
}

type SearchTurn = Result<Next<SearchBucketsOutput>, SearchBucketsError>;

impl Operation for SearchBucketsOperation {
    type Output = SearchBucketsOutput;
    type Error = SearchBucketsError;

    fn first(&mut self) -> SearchTurn {
        self.emit_bucket_scan()
    }

    fn next(&mut self, result: IoResult) -> SearchTurn {
        match self.state {
            SearchBucketsState::ScanBuckets => self.handle_bucket_scan(result.page()?),
            SearchBucketsState::CheckPermission | SearchBucketsState::CheckBelow => {
                self.handle_permission(result.child::<bool, AuthorizationError>()?)
            }
            SearchBucketsState::ReadGroup => self.handle_group_read(result.value()?),
            SearchBucketsState::ReadMetadata => self.handle_metadata_read(result.values()?),
        }
    }
}

impl SearchBucketsOperation {
    pub(super) const MAX_LIMIT: usize = 50;
    const SCAN_LIMIT: usize = 1_000;
    pub(super) const MAX_SCAN_ROWS: usize = 1_024;

    pub(super) fn with_budget(mut input: SearchBucketsInput, max_scan_rows: usize) -> Self {
        input.limit = input.limit.clamp(1, Self::MAX_LIMIT);
        input.query = input.query.to_lowercase();
        let next_start_after = input.start_after.clone();
        Self {
            input,
            state: SearchBucketsState::ScanBuckets,
            candidates: VecDeque::new(),
            current: None,
            pending: None,
            hits: Vec::new(),
            next_start_after,
            last_decided: None,
            max_scan_rows: max_scan_rows.min(Self::MAX_SCAN_ROWS),
            scanned_rows: 0,
        }
    }

    fn emit_bucket_scan(&mut self) -> SearchTurn {
        // A used-up budget ends the page at the scan position, so the next page goes on there.
        let remaining = self.max_scan_rows.saturating_sub(self.scanned_rows);
        if remaining == 0 {
            return self.finish();
        }
        self.state = SearchBucketsState::ScanBuckets;
        Ok(Next::Call(IoCall::Page {
            space: S3_BUCKET_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.next_start_after.clone(),
            limit: Self::SCAN_LIMIT.min(remaining),
        }))
    }

    fn handle_bucket_scan(
        &mut self,
        (values, next): (Vec<(Key, Value)>, Option<Key>),
    ) -> SearchTurn {
        self.collect_candidates(values)?;
        self.next_start_after = next;
        self.continue_search()
    }

    fn collect_candidates(&mut self, values: Vec<(Key, Value)>) -> Result<(), SearchBucketsError> {
        let remaining = self
            .max_scan_rows
            .checked_sub(self.scanned_rows)
            .ok_or(SearchBucketsError::Unavailable)?;
        if values.len() > remaining {
            return Err(SearchBucketsError::Unavailable);
        }
        self.scanned_rows += values.len();
        for (key, value) in values {
            let bucket = String::from_utf8(key.to_vec()).map_err(ConversionError::from)?;
            if bucket.starts_with("ws-") || !bucket.to_lowercase().contains(&self.input.query) {
                continue;
            }
            let info = BucketInfo::from_bytes(value.as_ref())?;
            if self
                .input
                .group_id
                .is_some_and(|group_id| group_id != info.group_id)
            {
                continue;
            }
            self.candidates.push_back(BucketCandidate {
                bucket,
                info,
                files_only: false,
            });
        }
        Ok(())
    }

    fn continue_search(&mut self) -> SearchTurn {
        if self.hits.len() >= self.input.limit {
            return self.finish();
        }
        if let Some(candidate) = self.candidates.pop_front() {
            self.last_decided = Some(candidate.bucket.as_bytes().into());
            self.current = Some(candidate);
            self.state = SearchBucketsState::CheckPermission;
            return self.emit_permission_check();
        }
        if self.next_start_after.is_some() {
            return self.emit_bucket_scan();
        }
        self.finish()
    }

    fn emit_permission_check(&mut self) -> SearchTurn {
        let candidate = self.current.as_ref().ok_or(IoError::Unfinished)?;
        let (group_id, node_id) = (candidate.info.group_id, self.input.node_id);
        let mut path = candidate_path(&self.input, group_id, node_id, &candidate.bucket);
        if self.state == SearchBucketsState::CheckBelow {
            path.push('/');
        }
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.input.auth.clone(),
            path,
            required_permission: Permission::READ,
        });
        Ok(Next::Call(IoCall::child(check)))
    }

    fn handle_permission(&mut self, allowed: Result<bool, AuthorizationError>) -> SearchTurn {
        if !matches!(allowed, Ok(true)) {
            // Who may read the files of a whole bucket finds it. A visitor without an account and a
            // search for databases still need READ on the bucket itself.
            let input = &self.input;
            let below = match input.key.as_deref() {
                Some(key) => key.is_empty(),
                None => !input.database && !input.auth.user_id.is_nil(),
            };
            if below && self.state == SearchBucketsState::CheckPermission {
                self.state = SearchBucketsState::CheckBelow;
                return self.emit_permission_check();
            }
            self.current = None;
            return self.continue_search();
        }
        let candidate = self.current.as_mut().ok_or(IoError::Unfinished)?;
        candidate.files_only = self.state == SearchBucketsState::CheckBelow;
        let key = candidate.info.group_id.to_bytes().to_vec();
        self.state = SearchBucketsState::ReadGroup;
        Ok(Next::Call(read_row(GROUP_KEYSPACE, key)))
    }

    fn handle_group_read(&mut self, value: Option<Value>) -> SearchTurn {
        let group_name = value
            .map(|value| Group::from_bytes(value.as_ref()))
            .transpose()?
            .map(|group| group.display_name);
        let candidate = self.current.take().ok_or(IoError::Unfinished)?;
        let arn = ArunaArn::s3_bucket(self.input.realm_id, self.input.node_id, &candidate.bucket)?
            .to_string();
        let set_id = (candidate.info.distribution.as_ref()).map(|binding| binding.set_id);
        let hit = BucketSearchHit {
            arn,
            bucket: candidate.bucket,
            node_id: self.input.node_id,
            group_id: candidate.info.group_id,
            group_name,
            created_at: candidate.info.created_at,
            set_id,
            metadata: None,
            public: false,
        };
        if candidate.files_only {
            self.hits.push(hit);
            return self.continue_search();
        }
        self.state = SearchBucketsState::ReadMetadata;
        let key: Key = hit.bucket.as_bytes().to_vec().into();
        let reads = match set_id {
            Some(set_id) => vec![(DISTRIBUTION_KEYSPACE, set_id.to_bytes().to_vec().into())],
            None => vec![
                (BUCKET_METADATA_KEYSPACE, key.clone()),
                (BUCKET_CREATION_KEYSPACE, key),
            ],
        };
        self.pending = Some(hit);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Adds the current metadata to a pending hit; a database search keeps only databases.
    fn handle_metadata_read(&mut self, values: Vec<Option<Value>>) -> SearchTurn {
        let mut hit = self.pending.take().ok_or(IoError::Unfinished)?;
        let mut values = values.into_iter();
        let metadata = match hit.set_id {
            Some(_) => match values.next().flatten() {
                Some(value) => {
                    let view = DistributionView::from_bytes(value.as_ref())?;
                    (view.snapshot().config.settings.metadata.clone()).map(|metadata| *metadata)
                }
                None => None,
            },
            None => match (values.next().flatten(), values.next().flatten()) {
                (Some(row), creation) => {
                    let stored = StoredMetadata::from_bytes(row.as_ref())?;
                    (stored.incarnation
                        == incarnation(creation.as_ref().map(|value| value.as_ref())))
                    .then_some(stored.metadata)
                }
                (None, _) => None,
            },
        };
        if !self.input.database || metadata.as_ref().is_some_and(|metadata| metadata.database) {
            hit.metadata = metadata;
            self.hits.push(hit);
        }
        self.continue_search()
    }

    fn finish(&mut self) -> SearchTurn {
        // Candidates left in the queue were scanned past but never decided, so
        // the continuation is the last decided bucket rather than the batch end.
        let next_start_after = if self.candidates.is_empty() {
            self.next_start_after.take()
        } else {
            self.last_decided.take()
        };
        Ok(Next::Done(SearchBucketsOutput {
            hits: std::mem::take(&mut self.hits),
            next_start_after,
            scanned_rows: self.scanned_rows,
        }))
    }
}

/// The path a candidate's READ is checked on: the asked key inside the bucket, else its root.
pub(super) fn candidate_path(
    input: &SearchBucketsInput,
    group_id: GroupId,
    node_id: NodeId,
    bucket: &str,
) -> String {
    match input.key.as_deref().filter(|key| !key.is_empty()) {
        Some(key) => object_permission_path(input.realm_id, group_id, node_id, bucket, key),
        None => bucket_permission_path(input.realm_id, group_id, node_id, bucket),
    }
}

#[cfg(test)]
#[path = "search_tests.rs"]
mod tests;
