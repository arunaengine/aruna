//! Checks where a query result goes and opens its expiry intent before any worker runs: an
//! ordinary bucket of this node, neither locked nor distributed, and a key the caller may write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::query::{IntentState, ResultFormat, ResultIntent, ResultScope, ResultTarget};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BucketInfo, ensure_confined_path, object_permission_path,
};
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use thiserror::Error;
use ulid::Ulid;

use super::readable::{ReadableBucketOperation, ReadableError};
use super::result_expiry::{OpenIntentOperation, ResultExpiryError};
use crate::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};

/// The folder a result goes to when the request names no key.
pub const RESULT_PREFIX: &str = "_query_results/";
/// How long a result under the default key lives when the request sets nothing.
const DEFAULT_TTL_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Debug, Error, PartialEq)]
pub enum ResultScopeError {
    #[error(transparent)]
    Bucket(#[from] ReadableError),
    #[error("query results are stored in buckets that are not distributed")]
    Distributed,
    #[error(transparent)]
    Guard(BucketGuardError),
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Authorize(AuthorizeError),
    #[error("the result intent was not opened: {0}")]
    Storage(String),
}

impl From<IoError> for ResultScopeError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.to_string())
    }
}

/// Where one query's result goes, as the request asks.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultRequest {
    pub bucket: String,
    pub key: Option<String>,
    /// A stored format: Parquet, CSV or Arrow IPC.
    pub format: ResultFormat,
    /// Seconds until the result is purged. Absent: a day under the default key and kept
    /// elsewhere; `Some(None)` keeps it.
    pub expires_in_secs: Option<Option<u64>>,
    pub query_id: Ulid,
    /// The shortest life a result may have, past every run of its worker.
    pub min_ttl_ms: u64,
}

/// The write scope of the worker grant, its target and when the result expires.
#[derive(Debug, PartialEq)]
pub struct ResultPlace {
    pub scope: ResultScope,
    pub target: ResultTarget,
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, PartialEq)]
enum Step {
    Bucket,
    Allow,
    Guard,
    Intent,
}

/// The expiry intent a result opens: its row key, the intent and when it is due.
#[derive(Debug, PartialEq)]
struct OpenedIntent {
    key: Vec<u8>,
    intent: ResultIntent,
    due_ms: u64,
}

/// Checks the result bucket, then the caller's write of the result key before the table bucket
/// and read-only guard, then opens the result's expiry intent when it expires.
#[derive(Debug, PartialEq)]
pub struct ResultScopeOperation {
    auth: AuthContext,
    ids: (RealmId, NodeId),
    request: ResultRequest,
    key: String,
    ttl_ms: Option<u64>,
    bucket: Option<(BucketInfo, u128)>,
    intent: Option<OpenedIntent>,
    now_ms: u64,
    step: Step,
}

type Turn = Result<Next<ResultPlace>, ResultScopeError>;

fn extension(format: ResultFormat) -> Result<&'static str, ResultScopeError> {
    match format {
        ResultFormat::Parquet => Ok("parquet"),
        ResultFormat::Csv => Ok("csv"),
        ResultFormat::Tsv => Ok("tsv"),
        ResultFormat::ArrowIpc => Ok("arrow"),
        ResultFormat::Xlsx => Ok("xlsx"),
        ResultFormat::Json => Err(ResultScopeError::Invalid(
            "a stored result is Parquet, CSV, TSV, Arrow IPC or XLSX".into(),
        )),
    }
}

impl ResultScopeOperation {
    pub fn new(auth: &AuthContext, ids: (RealmId, NodeId), request: ResultRequest) -> Self {
        Self {
            auth: auth.clone(),
            ids,
            key: String::new(),
            ttl_ms: None,
            request,
            bucket: None,
            intent: None,
            now_ms: 0,
            step: Step::Bucket,
        }
    }

    fn scope(&self) -> Result<&(BucketInfo, u128), ResultScopeError> {
        (self.bucket.as_ref()).ok_or_else(|| ResultScopeError::Storage("no bucket".into()))
    }

    /// Opens the expiry intent of a result that expires; one that stays is placed at once.
    fn open_intent(&mut self) -> Turn {
        let Some(ttl_ms) = self.ttl_ms else {
            return self.placed(None);
        };
        let group_id = self.scope()?.0.group_id;
        let due = self.now_ms.saturating_add(ttl_ms);
        let intent = ResultIntent {
            state: IntentState::Open,
            group_id,
            bucket: self.request.bucket.clone(),
            key: self.key.clone(),
            query_id: self.request.query_id,
        };
        let open = OpenIntentOperation::new(due, intent.clone());
        let key = open.key().to_vec();
        self.intent = Some(OpenedIntent {
            key,
            intent,
            due_ms: due,
        });
        self.step = Step::Intent;
        Ok(Next::Call(IoCall::child(open)))
    }

    fn placed(&mut self, expires_at_ms: Option<u64>) -> Turn {
        let (info, incarnation) = self.bucket.take().ok_or(IoError::Unfinished)?;
        let fence = match self.intent.take() {
            Some(OpenedIntent { key, intent, .. }) => {
                let fence = intent.fence(key);
                Some(fence.map_err(|error| ResultScopeError::Storage(error.to_string()))?)
            }
            None => None,
        };
        let scope = ResultScope {
            group_id: info.group_id,
            bucket: self.request.bucket.clone(),
            incarnation,
            key: self.key.clone(),
            query_id: self.request.query_id,
            intent: fence,
        };
        let target = ResultTarget {
            bucket: self.request.bucket.clone(),
            key: self.key.clone(),
            format: self.request.format,
        };
        Ok(Next::Done(ResultPlace {
            scope,
            target,
            expires_at_ms,
        }))
    }
}

impl Operation for ResultScopeOperation {
    type Output = ResultPlace;
    type Error = ResultScopeError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn {
        let request = &self.request;
        let extension = extension(request.format)?;
        let default_key = format!("{RESULT_PREFIX}{}.{extension}", request.query_id);
        let key = request.key.clone().unwrap_or(default_key);
        let invalid =
            || ResultScopeError::Invalid("the result key is not a valid object key".into());
        if key.is_empty() || ensure_confined_path(Path::new(&key)).is_err() {
            return Err(invalid());
        }
        let ttl_ms = match request.expires_in_secs {
            Some(seconds) => seconds.map(|seconds| seconds.saturating_mul(1000)),
            None => request.key.is_none().then_some(DEFAULT_TTL_MS),
        };
        if ttl_ms.is_some_and(|ttl| ttl < request.min_ttl_ms) {
            return Err(ResultScopeError::Invalid(format!(
                "a result must live at least {} seconds",
                request.min_ttl_ms / 1000
            )));
        }
        (self.key, self.ttl_ms) = (key, ttl_ms);
        let read = ReadableBucketOperation::new(self.request.bucket.clone());
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.step {
            Step::Bucket => {
                let bucket = result.child::<(BucketInfo, u128), ReadableError>()??;
                // The empty-head and expiry fences hold only on this node.
                if bucket.0.distribution.is_some() {
                    return Err(ResultScopeError::Distributed);
                }
                self.bucket = Some(bucket);
                let (realm, node) = self.ids;
                let group = self.scope()?.0.group_id;
                let path =
                    object_permission_path(realm, group, node, &self.request.bucket, &self.key);
                let check = AuthorizeOperation::new(
                    realm,
                    &self.auth,
                    &path,
                    &Permission::WRITE,
                    PolicyRequestExtras::rest(),
                );
                self.step = Step::Allow;
                Ok(Next::Call(IoCall::child(check)))
            }
            Step::Allow => {
                let allowed = result.child::<(), AuthorizeError>()?;
                allowed.map_err(ResultScopeError::Authorize)?;
                self.step = Step::Guard;
                let guard = BucketGuardOperation::new(self.request.bucket.clone());
                Ok(Next::Call(IoCall::child(guard)))
            }
            Step::Guard => {
                let guarded = result.child::<(), BucketGuardError>()?;
                guarded.map_err(ResultScopeError::Guard)?;
                self.open_intent()
            }
            Step::Intent => {
                let opened = result.child::<(), ResultExpiryError>()?;
                opened.map_err(|error| ResultScopeError::Storage(error.to_string()))?;
                let due = self.intent.as_ref().map(|opened| opened.due_ms);
                self.placed(due)
            }
        }
    }
}

#[cfg(test)]
#[path = "stored_result_tests.rs"]
mod tests;
