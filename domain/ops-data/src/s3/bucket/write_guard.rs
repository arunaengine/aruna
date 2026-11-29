//! Refuses a write addressed to an offered bucket, to the bucket of a folder being unbound, or to a
//! table bucket outside the few S3 writes its layout allows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The write path calls it, so the read-only rule lives with the registration, not in a handler.

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{
    OFFERED_DIRECTORY_KEYSPACE, SYNCED_FOLDER_KEYSPACE, TABLE_BUCKET_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::offered_directory::OfferedDirectory;
use aruna_core::structs::storage::table_bucket::{KeyKind, TableBucket, bucket_key, key_kind};
use aruna_core::structs::synced_folder::{FolderState, SyncedFolder, bucket_folder};
use aruna_core::types::Value;
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum BucketGuardError {
    #[error("bucket `{0}` is an offered directory and is read-only")]
    ReadOnly(String),
    /// Table buckets take writes only through the table catalog and their own S3 rules.
    #[error("bucket `{0}` is a table bucket and takes no such write")]
    TableBucket(String),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
}

impl From<IoError> for BucketGuardError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// Checks that `bucket` takes writes: neither an offered directory nor the bucket of a synced
/// folder that is being unbound.
#[derive(Debug, PartialEq)]
pub struct BucketGuardOperation {
    bucket: String,
    /// Whether the folder row is read, after the offered directory row.
    folder: bool,
    /// The S3 write a table bucket checks against [`table_write_allowed`]; others refuse there.
    s3: Option<S3Request>,
}

/// The S3 writes a table bucket or a query result weighs, by their S3 operation name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3Write {
    PutObject,
    CreateUpload,
    UploadPart,
    CompleteUpload,
    AbortUpload,
    DeleteObject,
    DeleteBucket,
}

impl S3Write {
    /// The write an S3 operation name is; `None` for any other operation.
    pub fn parse(operation: &str) -> Option<Self> {
        Some(match operation {
            "PutObject" => Self::PutObject,
            "CreateMultipartUpload" => Self::CreateUpload,
            "UploadPart" => Self::UploadPart,
            "CompleteMultipartUpload" => Self::CompleteUpload,
            "AbortMultipartUpload" => Self::AbortUpload,
            "DeleteObject" => Self::DeleteObject,
            "DeleteBucket" => Self::DeleteBucket,
            _ => return None,
        })
    }

    /// Whether the write uploads one object, by a single request or by multipart.
    pub fn uploads(self) -> bool {
        !matches!(self, Self::DeleteObject | Self::DeleteBucket)
    }
}

/// One S3 write request: its operation, object key and whether it names a version.
#[derive(Clone, Debug, PartialEq, Eq)]
struct S3Request {
    operation: String,
    key: Option<String>,
    version: bool,
}

/// Whether an S3 write `operation` on `key` of a table bucket is one its layout allows: immutable
/// table files created once, a release crate deleted by exact version, or the empty bucket.
pub fn table_write_allowed(operation: &str, key: Option<&str>, version: bool) -> bool {
    let kind = key.and_then(key_kind);
    match S3Write::parse(operation) {
        Some(S3Write::DeleteObject) => version && kind == Some(KeyKind::Release),
        Some(S3Write::DeleteBucket) => key.is_none(),
        Some(_) => kind == Some(KeyKind::TableFile),
        None => false,
    }
}

impl BucketGuardOperation {
    /// The guard of every write path but S3: a table bucket refuses it.
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            folder: false,
            s3: None,
        }
    }

    /// The guard of the S3 surface, which admits on a table bucket what [`table_write_allowed`]
    /// allows for `operation` on `key`, `version` telling whether the request names a version.
    pub fn for_s3(
        bucket: impl Into<String>,
        operation: &str,
        key: Option<&str>,
        version: bool,
    ) -> Self {
        let s3 = S3Request {
            operation: operation.to_string(),
            key: key.map(str::to_string),
            version,
        };
        Self {
            s3: Some(s3),
            ..Self::new(bucket)
        }
    }

    fn read(key_space: &str, key: Vec<u8>) -> Next<()> {
        Next::Call(IoCall::Read(vec![(key_space.to_string(), key.into())]))
    }

    fn read_only(&self) -> BucketGuardError {
        BucketGuardError::ReadOnly(self.bucket.clone())
    }

    fn offered(&mut self, values: Vec<Option<Value>>) -> Result<Next<()>, BucketGuardError> {
        let mut values = values.into_iter();
        let (value, table) = (values.next().flatten(), values.next().flatten());
        let table = table.map(|row| TableBucket::from_bytes(&row)).transpose()?;
        let s3 = self.s3.as_ref();
        let allowed =
            s3.is_some_and(|s3| table_write_allowed(&s3.operation, s3.key.as_deref(), s3.version));
        if table.is_some() && !allowed {
            return Err(BucketGuardError::TableBucket(self.bucket.clone()));
        }
        if value
            .map(|value| OfferedDirectory::from_bytes(&value))
            .transpose()?
            .is_some()
        {
            return Err(self.read_only());
        }
        let Some(folder_id) = bucket_folder(&self.bucket) else {
            return Ok(Next::Done(()));
        };
        self.folder = true;
        Ok(Self::read(
            SYNCED_FOLDER_KEYSPACE,
            folder_id.to_bytes().to_vec(),
        ))
    }

    fn folder(&self, value: Option<Value>) -> Result<Next<()>, BucketGuardError> {
        let folder = value
            .map(|value| SyncedFolder::from_bytes(&value))
            .transpose()?;
        match folder {
            Some(folder) if folder.state == FolderState::Deleting => Err(self.read_only()),
            _ => Ok(Next::Done(())),
        }
    }
}

impl Operation for BucketGuardOperation {
    type Output = ();
    type Error = BucketGuardError;

    fn first(&mut self) -> Result<Next<()>, BucketGuardError> {
        Ok(Next::Call(IoCall::Read(vec![
            (
                OFFERED_DIRECTORY_KEYSPACE.to_string(),
                self.bucket.as_bytes().into(),
            ),
            (
                TABLE_BUCKET_KEYSPACE.to_string(),
                bucket_key(&self.bucket).into(),
            ),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, BucketGuardError> {
        let values = result.values()?;
        match self.folder {
            false => self.offered(values),
            true => self.folder(values.into_iter().next().flatten()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ulid::Ulid;

    fn values(value: Option<Vec<u8>>) -> IoResult {
        IoResult::Values(vec![value.map(Into::into)])
    }

    fn rows(offered: Option<Vec<u8>>, table: Option<Vec<u8>>) -> IoResult {
        IoResult::Values(vec![offered.map(Into::into), table.map(Into::into)])
    }

    // An ordinary bucket that is neither offered nor a folder bucket takes writes.
    #[test]
    fn plain_bucket_writes() {
        let mut operation = BucketGuardOperation::new("plain");
        let Ok(Next::Call(IoCall::Read(keys))) = operation.first() else {
            panic!("the guard starts with a read");
        };
        assert_eq!(keys[0].0, OFFERED_DIRECTORY_KEYSPACE);
        assert_eq!(keys[1].0, TABLE_BUCKET_KEYSPACE);
        assert_eq!(operation.next(rows(None, None)), Ok(Next::Done(())));
    }

    // A folder bucket is checked against its folder; a missing folder row takes writes.
    #[test]
    fn folder_bucket_checked() {
        let folder_id = Ulid::from_bytes([3; 16]);
        let bucket = aruna_core::structs::synced_folder::folder_bucket(folder_id);
        let mut operation = BucketGuardOperation::new(bucket);
        operation.first().unwrap();
        let folder =
            BucketGuardOperation::read(SYNCED_FOLDER_KEYSPACE, folder_id.to_bytes().to_vec());
        assert_eq!(operation.next(rows(None, None)), Ok(folder));
        assert_eq!(operation.next(values(None)), Ok(Next::Done(())));
    }

    // An undecodable row refuses the write, and so does a result that answers no read.
    #[test]
    fn failures_refuse() {
        let mut operation = BucketGuardOperation::new("plain");
        operation.first().unwrap();
        assert!(matches!(
            operation.next(rows(Some(vec![0xFF]), None)),
            Err(BucketGuardError::Conversion(_))
        ));
        let conflict = BucketGuardError::from(IoError::Conflict);
        assert_eq!(conflict, StorageError::TransactionConflict.into());
        let mut operation = BucketGuardOperation::new("plain");
        operation.first().unwrap();
        assert!(operation.next(IoResult::Done).is_err());
    }

    // A table bucket refuses every guarded write but the S3 surface, which checks its layout.
    #[test]
    fn table_buckets_refuse() {
        let row = TableBucket {
            incarnation: 7,
            created_at_ms: 1,
            created_by: aruna_core::user::id::UserId::local(
                Ulid(1),
                aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]),
            ),
        };
        let table = || rows(None, Some(row.to_bytes().unwrap()));
        let mut operation = BucketGuardOperation::new("tables");
        operation.first().unwrap();
        let refused = BucketGuardError::TableBucket("tables".to_string());
        assert_eq!(operation.next(table()), Err(refused));
        let file = "_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000001/data/a.parquet";
        let mut operation = BucketGuardOperation::for_s3("tables", "PutObject", Some(file), false);
        operation.first().unwrap();
        assert_eq!(operation.next(table()), Ok(Next::Done(())));
        let mut operation = BucketGuardOperation::for_s3("tables", "PutObject", Some("a"), false);
        operation.first().unwrap();
        assert!(operation.next(table()).is_err());

        assert!(table_write_allowed("PutObject", Some(file), false));
        assert!(!table_write_allowed(
            "PutObject",
            Some("_tables/ns/t/pointer.json"),
            false
        ));
        assert!(!table_write_allowed("PutObject", Some("loose.csv"), false));
        assert!(!table_write_allowed("CopyObject", Some(file), false));
        let release = "_releases/ns/t/v1.rocrate.json";
        assert!(table_write_allowed("DeleteObject", Some(release), true));
        assert!(!table_write_allowed("DeleteObject", Some(release), false));
        assert!(!table_write_allowed("DeleteObject", Some(file), true));
        assert!(table_write_allowed("DeleteBucket", None, false));
    }
}
