//! The table commit a node-pinned ingest or compaction job finishes with, carried in a field of
//! its spec only the server sets, and the receipt its pointer commit writes once per job.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::calls::IoError;
use crate::errors::ConversionError;
use crate::structs::execution::job::identity::JobId;
use crate::structs::execution::job::local::{JobRecord, job_record_key};
use crate::structs::identity::auth::AuthContext;
use crate::structs::storage::backend_import::TokenGrant;
use crate::types::{Key, Value};
use crate::user::id::UserId;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableJobKind {
    Ingest,
    Compact,
}

/// What admission captured about the target table; the finish rechecks every field of it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableJob {
    pub kind: TableJobKind,
    pub bucket: String,
    pub incarnation: u128,
    pub namespace: String,
    pub table: String,
    pub table_uuid: String,
    /// Compaction only: the snapshot it read.
    pub base_snapshot_id: Option<i64>,
    /// Compaction only: the data files its output replaces.
    pub replaced: Vec<String>,
    /// The workspace bucket and key prefix the job writes its files and commit spec below.
    pub workspace: String,
    pub prefix: String,
    /// The caller as admitted, restrictions and session included; the finish acts as it.
    pub auth: AuthContext,
    /// The token the admitting request validated; the finish reads only while it holds.
    pub grant: TokenGrant,
}

/// What a finished table job's commit acts with: the job, its claim and the attempt it ran.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableFinish {
    pub job_id: JobId,
    pub token: Ulid,
    pub attempt: u64,
    pub created_by: UserId,
    pub job: TableJob,
    /// The exact version of every workspace key the attempt stored, its commit spec included;
    /// the finish reads these and nothing newer.
    pub outputs: BTreeMap<String, Ulid>,
}

/// Why a table commit did not happen.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FinishError {
    /// The job's cancel committed first.
    #[error("the job was cancelled before its commit")]
    Cancelled,
    /// Another attempt holds the job now.
    #[error("the job's claim moved to another attempt")]
    ClaimLost,
    /// Worth another pass later: a busy worker, storage or a table that moved meanwhile.
    #[error("the commit may succeed later: {0}")]
    Retry(String),
    /// The commit can never happen as admitted.
    #[error("the commit was refused: {0}")]
    Refused(String),
}

impl From<IoError> for FinishError {
    fn from(error: IoError) -> Self {
        Self::Retry(error.to_string())
    }
}

/// The stored job row a table commit fences on, while the attempt holding `token` still owns
/// the job and no cancel came first.
pub fn claimed_row(row: Option<Value>, token: Ulid) -> Result<Value, FinishError> {
    let row = row.ok_or(FinishError::ClaimLost)?;
    let record = JobRecord::from_bytes(row.as_ref());
    let record = record.map_err(|error| FinishError::Retry(error.to_string()))?;
    let claimed = record.claim.as_ref().map(|claim| claim.claim_token);
    if claimed != Some(token) || record.state.is_terminal() {
        return Err(FinishError::ClaimLost);
    }
    match record.cancel_requested {
        true => Err(FinishError::Cancelled),
        false => Ok(row),
    }
}

/// The receipt of one table job's commit, written inside the pointer transaction. A finish that
/// finds it settles as succeeded and never commits again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableReceipt {
    pub attempt: u64,
    pub bucket: String,
    pub incarnation: u128,
    pub namespace: String,
    pub table: String,
    pub table_uuid: String,
    pub metadata_location: String,
    pub snapshot_id: i64,
    pub output_summary: String,
}

impl TableReceipt {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// A stored row: the receipt and the pointer version id its transaction appended.
    pub fn from_row(bytes: &[u8]) -> Result<(Self, Ulid), ConversionError> {
        let split = bytes.len().checked_sub(16);
        let split = split.ok_or_else(|| ConversionError::InvalidLength("receipt".into()))?;
        let (receipt, version) = bytes.split_at(split);
        let version: [u8; 16] = version
            .try_into()
            .map_err(|_| ConversionError::InvalidLength("receipt".into()))?;
        Ok((postcard::from_bytes(receipt)?, Ulid::from_bytes(version)))
    }

    /// The receipt row key of `job_id`, the same across all its attempts.
    pub fn key(job_id: JobId) -> Key {
        job_record_key(job_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_row_roundtrips() {
        // The stored row is the receipt followed by the pointer version its commit wrote.
        let receipt = TableReceipt {
            attempt: 2,
            bucket: "tables".into(),
            incarnation: 7,
            namespace: "lab".into(),
            table: "runs".into(),
            table_uuid: "0198a5b2-7c1e-7000-8000-000000000001".into(),
            metadata_location: "s3://tables/_tables/lab/runs/x/metadata/1.json".into(),
            snapshot_id: 42,
            output_summary: "2 files".into(),
        };
        let version = Ulid::from_parts(9, 9);
        let row = [receipt.to_bytes().unwrap(), version.to_bytes().to_vec()].concat();
        assert_eq!(TableReceipt::from_row(&row).unwrap(), (receipt, version));
        assert!(TableReceipt::from_row(&[1, 2]).is_err());
    }
}
