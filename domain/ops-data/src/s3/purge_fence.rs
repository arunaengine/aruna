//! Keys, reads and checks the per bucket write fence that a permanent purge holds, and the table
//! bucket registration every publication checks its write class against.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::IoError;
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{PURGE_FENCE_KEYSPACE, TABLE_BUCKET_KEYSPACE};
use aruna_core::structs::storage::storage_purge::StoragePurgeFence;
use aruna_core::structs::storage::table_bucket::{
    TableBucket, TableWrite, bucket_key, table_allows,
};
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;

use crate::distribution::guard::{GuardError, WriteAuthority, authority_reads, check_authority};

#[derive(Debug, Error, PartialEq)]
pub enum PurgeFenceError {
    #[error("writes to this object scope are suspended while a permanent purge is in progress")]
    Suspended,
    #[error("another permanent purge already owns this bucket's write fence")]
    Busy,
    #[error("the permanent-purge fence record is invalid")]
    Invalid,
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("unexpected permanent-purge fence event: {0}")]
    Unexpected(String),
    /// The distributed bucket write lost its authority before it committed.
    #[error(transparent)]
    Distribution(GuardError),
    /// A table bucket takes no such write, or the bucket is not the one the write was admitted on.
    #[error("this table bucket takes no such write")]
    TableBucket,
    #[error("the table bucket registration is unreadable: {0}")]
    Registration(String),
}

impl From<IoError> for PurgeFenceError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            other => Self::Unexpected(other.to_string()),
        }
    }
}

pub fn fence_key(bucket: &str) -> Key {
    ByteView::from(bucket.as_bytes().to_vec())
}

/// Checks the fence row of [`fence_key`] that a write to `key` read.
pub fn check_fence_row(
    value: Option<&[u8]>,
    bucket: &str,
    key: &str,
) -> Result<(), PurgeFenceError> {
    let fence = value
        .map(|value| StoragePurgeFence::from_bytes(value).map_err(|_| PurgeFenceError::Invalid))
        .transpose()?;
    check_decoded_fence(fence.as_ref(), bucket, key)
}

/// The purge fence and table registration of `bucket` and, for a write to a distributed bucket,
/// the record and fence rows its authority is checked against, all read in the publication.
pub fn publication_rows(bucket: &str, authority: Option<&WriteAuthority>) -> Vec<(String, Key)> {
    let mut reads = fence_rows(bucket);
    if let Some(authority) = authority {
        reads.extend(authority_reads(authority.binding.set_id));
    }
    reads
}

/// The purge fence and the table registration of `bucket`, which a delete reads together.
pub fn fence_rows(bucket: &str) -> Vec<(String, Key)> {
    vec![
        (PURGE_FENCE_KEYSPACE.to_string(), fence_key(bucket)),
        (TABLE_BUCKET_KEYSPACE.to_string(), bucket_key(bucket).into()),
    ]
}

/// Checks the two values of [`fence_rows`] for a write of `table` to `key`.
pub fn check_fences(
    purge: Option<&[u8]>,
    registration: Option<&[u8]>,
    (bucket, key): (&str, &str),
    table: Option<&TableWrite>,
) -> Result<(), PurgeFenceError> {
    check_fence_row(purge, bucket, key)?;
    let registration = registration.map(TableBucket::from_bytes).transpose();
    let registration =
        registration.map_err(|error| PurgeFenceError::Registration(error.to_string()))?;
    match table_allows(registration.as_ref(), table, key) {
        true => Ok(()),
        false => Err(PurgeFenceError::TableBucket),
    }
}

/// Checks the values of [`publication_rows`]: no purge fence covers the key, a table bucket takes
/// the write's class, and the write still holds its distributed authority.
pub fn check_published(
    values: Vec<Option<Value>>,
    (bucket, key): (&str, &str),
    authority: Option<&WriteAuthority>,
    table: Option<&TableWrite>,
) -> Result<(), PurgeFenceError> {
    let expected = 2 + 2 * usize::from(authority.is_some());
    if values.len() != expected {
        return Err(PurgeFenceError::Unexpected(
            "a publication read".to_string(),
        ));
    }
    let mut values = values.into_iter();
    let (purge, registration) = (values.next().flatten(), values.next().flatten());
    check_fences(
        purge.as_deref(),
        registration.as_deref(),
        (bucket, key),
        table,
    )?;
    let Some(authority) = authority else {
        return Ok(());
    };
    let (record, fence) = (values.next().flatten(), values.next().flatten());
    check_authority(authority, key, record.as_deref(), fence.as_deref())
        .map_err(PurgeFenceError::Distribution)
}

pub fn check_decoded_fence(
    fence: Option<&StoragePurgeFence>,
    bucket: &str,
    key: &str,
) -> Result<(), PurgeFenceError> {
    let Some(fence) = fence else {
        return Ok(());
    };
    if fence.scope.bucket() != bucket {
        return Err(PurgeFenceError::Invalid);
    }
    if fence.scope.matches_key(bucket, key) {
        Err(PurgeFenceError::Suspended)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distribution::guard::write_authority;
    use crate::distribution::test_record::{binding, record};
    use aruna_core::structs::storage::distribution::fence::{LocalFence, RangeFence};
    use aruna_core::structs::storage::distribution::route::RouteError;
    use ulid::Ulid;

    fn answer(record: Vec<u8>, fence: Option<Vec<u8>>) -> Vec<Option<Value>> {
        vec![None, None, Some(record.into()), fence.map(Into::into)]
    }

    #[test]
    fn late_fence_refuses() {
        // A write routed before its range was fenced fails in its publication transaction.
        let (snapshot, bytes) = record(true);
        let own = binding(&snapshot, 1, 5);
        let authority = write_authority(&own, "a", Some(&bytes), None).unwrap();
        // A distributed write reads the purge fence, record and fence row together.
        assert_eq!(publication_rows("bucket", Some(&authority)).len(), 4);
        let accepted = check_published(
            answer(bytes.clone(), None),
            ("bucket", "a"),
            Some(&authority),
            None,
        );
        assert_eq!(accepted, Ok(()));
        let mut fence = LocalFence::default();
        fence.fence_range(RangeFence {
            range_id: authority.range_id,
            transfer_id: Ulid::from_bytes([2; 16]),
            epoch: authority.epoch.0,
            since_ms: 0,
            uploads_open: false,
        });
        let fenced = answer(bytes, Some(fence.to_bytes().unwrap()));
        assert_eq!(
            check_published(fenced, ("bucket", "a"), Some(&authority), None),
            Err(PurgeFenceError::Distribution(GuardError::Route(
                RouteError::Moving(authority.range_id)
            )))
        );
    }

    #[test]
    fn ordinary_reads_purge() {
        assert_eq!(publication_rows("bucket", None).len(), 2);
    }

    #[test]
    fn table_rows_checked() {
        // A table bucket refuses an unclassed write; an ordinary bucket refuses a classed one.
        use aruna_core::structs::storage::table_bucket::TableClass;
        let row = TableBucket {
            incarnation: 2,
            created_at_ms: 0,
            created_by: aruna_core::user::id::UserId::nil(
                aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]),
            ),
        };
        let row = Some(Value::from(row.to_bytes().unwrap()));
        let key = "_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000001/data/a.parquet";
        let write = TableWrite {
            class: TableClass::DataOrMetadata,
            incarnation: 2,
        };
        let checked = |row: Option<Value>, table| {
            check_published(vec![None, row], ("bucket", key), None, table)
        };
        assert_eq!(
            checked(row.clone(), None),
            Err(PurgeFenceError::TableBucket)
        );
        assert_eq!(checked(row, Some(&write)), Ok(()));
        assert_eq!(
            checked(None, Some(&write)),
            Err(PurgeFenceError::TableBucket)
        );
        assert_eq!(checked(None, None), Ok(()));
    }
}
