//! Reads the table bucket registration of a bucket, which admits table writes and binds them to
//! the bucket incarnation, lists the table buckets of a group and pages a table's ledger.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, JOB_COMMIT_KEYSPACE, JOB_KEYSPACE, TABLE_BUCKET_KEYSPACE,
    TABLE_GROUP_KEYSPACE, TABLE_MARKER_KEYSPACE, TABLE_RETIREMENT_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::job_record_key;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::table_bucket::{
    RetirementEntry, TABLES_PREFIX, TableBucket, bucket_key, bucket_prefix, group_bucket,
    namespace_key, namespace_marker, retired_table, table_prefix,
};
use aruna_core::types::{GroupId, Key, Value};
use thiserror::Error;

use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
};
use crate::s3::object::lookup::{FoundVersion, VersionLookup, VersionLookupError};

/// Rows one listing or ledger page reads.
const PAGE_ROWS: usize = 256;

#[derive(Debug, Error, PartialEq)]
pub enum ReadTableError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("the table bucket could not be read: {0}")]
    Unreadable(String),
    #[error("the page cursor is not one an earlier page returned")]
    BadCursor,
}

impl From<aruna_core::calls::IoError> for ReadTableError {
    fn from(error: aruna_core::calls::IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// The registration of `bucket`, `None` for an ordinary bucket.
#[derive(Debug, PartialEq)]
pub struct ReadTableOperation {
    bucket: String,
}

impl ReadTableOperation {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
        }
    }
}

impl Operation for ReadTableOperation {
    type Output = Option<TableBucket>;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        let key = bucket_key(&self.bucket).into();
        Ok(Next::Call(IoCall::Read(vec![(
            TABLE_BUCKET_KEYSPACE.to_string(),
            key,
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        let row = result.values()?.into_iter().next().flatten();
        let row = row.map(|row| TableBucket::from_bytes(&row)).transpose()?;
        Ok(Next::Done(row))
    }
}

/// One page of a group's table buckets, or the node's when no group is named, by name, after a
/// cursor; the next cursor if any is left.
#[derive(Debug, PartialEq)]
pub struct ListTablesOperation {
    group_id: Option<GroupId>,
    after: Option<Key>,
    names: Vec<String>,
    next: Option<Key>,
}

fn unnamed() -> ConversionError {
    ConversionError::FromStrError("a table bucket name is not UTF-8".into())
}

/// The table buckets of one page and the cursor of the next.
pub type TablePage = (Vec<(String, TableBucket)>, Option<String>);

impl ListTablesOperation {
    /// Lists after `cursor`, which an earlier page of the same listing returned.
    pub fn new(group_id: Option<GroupId>, cursor: Option<&str>) -> Result<Self, ReadTableError> {
        let after = cursor.map(hex::decode).transpose();
        let after = after.map_err(|_| ReadTableError::BadCursor)?;
        let inside = |key: &Vec<u8>| match group_id {
            Some(group_id) => key.starts_with(&group_id.to_bytes()),
            None => true,
        };
        if after.as_ref().is_some_and(|key| !inside(key)) {
            return Err(ReadTableError::BadCursor);
        }
        Ok(Self {
            group_id,
            after: after.map(Key::from),
            names: Vec::new(),
            next: None,
        })
    }
}

impl Operation for ListTablesOperation {
    type Output = TablePage;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<TablePage>, ReadTableError> {
        let (space, prefix) = match self.group_id {
            Some(group_id) => (TABLE_GROUP_KEYSPACE, group_id.to_bytes().to_vec()),
            None => (TABLE_BUCKET_KEYSPACE, Vec::new()),
        };
        Ok(Next::Call(IoCall::Page {
            space: space.to_string(),
            prefix: Key::from(prefix),
            after: self.after.clone(),
            limit: PAGE_ROWS,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<TablePage>, ReadTableError> {
        let Some(group_id) = self.group_id else {
            let (rows, next) = result.page()?;
            let mut page = Vec::with_capacity(rows.len());
            for (key, value) in rows {
                let name = std::str::from_utf8(&key).map_err(|_| unnamed())?;
                page.push((name.to_string(), TableBucket::from_bytes(&value)?));
            }
            return Ok(Next::Done((page, next.map(hex::encode))));
        };
        if self.names.is_empty() && self.next.is_none() {
            let (rows, next) = result.page()?;
            self.next = next;
            for (key, _) in rows {
                let name = group_bucket(&key).ok_or_else(unnamed)?;
                self.names.push(name.to_string());
            }
            if !self.names.is_empty() {
                let reads = (self.names.iter())
                    .map(|name| (TABLE_BUCKET_KEYSPACE.to_string(), bucket_key(name).into()));
                return Ok(Next::Call(IoCall::Read(reads.collect())));
            }
            let next = self.next.take();
            return Ok(Next::Done((Vec::new(), next.map(hex::encode))));
        }
        let rows = std::mem::take(&mut self.names)
            .into_iter()
            .zip(result.values()?);
        let mut page = Vec::new();
        // An index row whose registration is gone names a bucket deleted meanwhile.
        for (name, row) in rows {
            if let Some(row) = row {
                page.push((name, TableBucket::from_bytes(&row)?));
            }
        }
        let next = self
            .next
            .take()
            .filter(|key| key.starts_with(group_id.to_bytes()));
        Ok(Next::Done((page, next.map(hex::encode))))
    }
}

/// The namespace marker of `namespace` in `bucket`: the id of the last catalog change there,
/// which a namespace delete and a table create guard on so they never interleave.
#[derive(Debug, PartialEq)]
pub struct ReadMarkerOperation {
    key: Key,
}

impl ReadMarkerOperation {
    pub fn new(bucket: &str, namespace: &str) -> Self {
        Self {
            key: namespace_marker(bucket, namespace).into(),
        }
    }
}

impl Operation for ReadMarkerOperation {
    type Output = Option<Value>;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        let space = TABLE_MARKER_KEYSPACE.to_string();
        Ok(Next::Call(IoCall::Read(vec![(space, self.key.clone())])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        Ok(Next::Done(result.values()?.into_iter().next().flatten()))
    }
}

/// Whether `bucket` is a table bucket with a live namespace. A whole-bucket purge asks it under
/// its fence, which every catalog write reads, so no namespace can appear after the answer.
#[derive(Debug, PartialEq)]
pub struct LiveTablesOperation {
    bucket: String,
    group_id: GroupId,
    step: LiveStep,
    namespaces: Vec<String>,
}

#[derive(Debug, PartialEq)]
enum LiveStep {
    Registration,
    List,
    Head,
}

impl LiveTablesOperation {
    pub fn new(bucket: impl Into<String>, group_id: GroupId) -> Self {
        Self {
            bucket: bucket.into(),
            group_id,
            step: LiveStep::Registration,
            namespaces: Vec::new(),
        }
    }

    fn list(&mut self, continuation: Option<ListContinuationToken>) -> LiveTurn {
        self.step = LiveStep::List;
        let list = ListBucketOperation::new(ListBucketInput {
            bucket: self.bucket.clone(),
            group_id: self.group_id,
            continuation_token: continuation,
            max_keys: None,
            prefix: Some(TABLES_PREFIX.to_string()),
            delimiter: Some("/".to_string()),
            start_after: None,
        });
        Ok(Next::Call(IoCall::child(list)))
    }

    fn head(&mut self) -> LiveTurn {
        let Some(namespace) = self.namespaces.pop() else {
            return Ok(Next::Done(false));
        };
        self.step = LiveStep::Head;
        let key = namespace_key(&namespace);
        let lookup = VersionLookup::new(self.bucket.clone(), key, None, false);
        Ok(Next::Call(IoCall::child(lookup)))
    }
}

type LiveTurn = Result<Next<bool>, ReadTableError>;

impl Operation for LiveTablesOperation {
    type Output = bool;
    type Error = ReadTableError;

    fn first(&mut self) -> LiveTurn {
        let key = bucket_key(&self.bucket).into();
        let space = TABLE_BUCKET_KEYSPACE.to_string();
        Ok(Next::Call(IoCall::Read(vec![(space, key)])))
    }

    fn next(&mut self, result: IoResult) -> LiveTurn {
        let failed = |error: &dyn std::fmt::Display| ReadTableError::Unreadable(error.to_string());
        match self.step {
            LiveStep::Registration => match result.values()?.into_iter().next().flatten() {
                Some(_) => self.list(None),
                None => Ok(Next::Done(false)),
            },
            LiveStep::List => {
                let listed = result.child::<ListBucketResult, ListBucketError>()?;
                let listed = listed.map_err(|error| failed(&error))?;
                let names = listed.common_prefixes.iter();
                let names = names.filter_map(|name| name.strip_prefix(TABLES_PREFIX));
                let names = names.filter_map(|name| name.strip_suffix('/'));
                self.namespaces.extend(names.map(str::to_string));
                match listed.continuation_token {
                    Some(token) => self.list(Some(token)),
                    None => self.head(),
                }
            }
            LiveStep::Head => match result.child::<FoundVersion, VersionLookupError>()? {
                Ok(_) => Ok(Next::Done(true)),
                Err(
                    VersionLookupError::NoSuchKey
                    | VersionLookupError::NoSuchVersion
                    | VersionLookupError::DeleteMarker,
                ) => self.head(),
                Err(error) => Err(failed(&error)),
            },
        }
    }
}

/// The head row of `key` as stored, which a fenced purge requires to stay as it was read.
#[derive(Debug, PartialEq)]
pub struct HeadRowOperation {
    key: Key,
}

impl HeadRowOperation {
    pub fn new(bucket: &str, key: &str) -> Result<Self, ReadTableError> {
        let key = BlobHeadKey::new(bucket, key).to_bytes()?;
        Ok(Self { key: key.into() })
    }
}

impl Operation for HeadRowOperation {
    type Output = Option<Value>;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        let space = BLOB_HEAD_KEYSPACE.to_string();
        Ok(Next::Call(IoCall::Read(vec![(space, self.key.clone())])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        Ok(Next::Done(result.values()?.into_iter().next().flatten()))
    }
}

/// The stored job row of `job_id` and its table commit receipt row, as they are, so a commit
/// can guard on both.
#[derive(Debug, PartialEq)]
pub struct CommitRowsOperation {
    job: Key,
}

impl CommitRowsOperation {
    pub fn new(job_id: JobId) -> Self {
        Self {
            job: job_record_key(job_id),
        }
    }
}

impl Operation for CommitRowsOperation {
    type Output = (Option<Value>, Option<Value>);
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        let rows = [JOB_KEYSPACE, JOB_COMMIT_KEYSPACE];
        let rows = rows.map(|space| (space.to_string(), self.job.clone()));
        Ok(Next::Call(IoCall::Read(rows.to_vec())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        let mut values = result.values()?.into_iter();
        let job = values.next().flatten();
        Ok(Next::Done((job, values.next().flatten())))
    }
}

/// One page of the ledger rows of `namespace.table` in `bucket`, decoded, after a cursor; the
/// next cursor if any is left. A row that does not decode fails the read.
#[derive(Debug, PartialEq)]
pub struct RetirementsOperation {
    prefix: Key,
    after: Option<Key>,
}

/// Ledger rows of one page and the key the next page starts after.
pub type LedgerPage = (Vec<(Key, RetirementEntry)>, Option<Key>);

impl RetirementsOperation {
    pub fn new((bucket, namespace, table): (&str, &str, &str), after: Option<Key>) -> Self {
        Self {
            prefix: table_prefix(bucket, namespace, table).into(),
            after,
        }
    }
}

impl Operation for RetirementsOperation {
    type Output = LedgerPage;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        Ok(Next::Call(IoCall::Page {
            space: TABLE_RETIREMENT_KEYSPACE.to_string(),
            prefix: self.prefix.clone(),
            after: self.after.clone(),
            limit: PAGE_ROWS,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        let (rows, next) = result.page()?;
        let mut page = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            page.push((key, RetirementEntry::from_row(&value)?));
        }
        Ok(Next::Done((page, next)))
    }
}

/// One page of the tables the ledger of `bucket` names, also dropped ones, after a cursor; the
/// next cursor if any is left. A row key that names no table fails the read.
#[derive(Clone, Debug, PartialEq)]
pub struct LedgerTablesOperation {
    bucket: String,
    after: Option<Key>,
}

/// The `(namespace, table)` names of one ledger page and the key the next page starts after.
pub type LedgerTables = (Vec<(String, String)>, Option<Key>);

impl LedgerTablesOperation {
    pub fn new(bucket: &str, after: Option<Key>) -> Self {
        Self {
            bucket: bucket.to_string(),
            after,
        }
    }
}

impl Operation for LedgerTablesOperation {
    type Output = LedgerTables;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<Self::Output>, ReadTableError> {
        Ok(Next::Call(IoCall::Page {
            space: TABLE_RETIREMENT_KEYSPACE.to_string(),
            prefix: bucket_prefix(&self.bucket).into(),
            after: self.after.clone(),
            limit: PAGE_ROWS,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ReadTableError> {
        let (rows, next) = result.page()?;
        let mut tables = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let named = retired_table(&self.bucket, &key);
            let (namespace, table) = named.ok_or_else(|| {
                ReadTableError::Unreadable("a ledger row key names no table".to_string())
            })?;
            tables.push((namespace.to_string(), table.to_string()));
        }
        Ok(Next::Done((tables, next)))
    }
}

/// Removes retirement rows whose objects a collection has purged.
#[derive(Debug, PartialEq)]
pub struct DropRetirementsOperation {
    keys: Vec<Key>,
}

impl DropRetirementsOperation {
    pub fn new(keys: Vec<Key>) -> Self {
        Self { keys }
    }
}

impl Operation for DropRetirementsOperation {
    type Output = ();
    type Error = ReadTableError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, ReadTableError> {
        let space = TABLE_RETIREMENT_KEYSPACE.to_string();
        let rows = self.keys.iter().map(|key| (space.clone(), key.clone()));
        Ok(Next::Call(IoCall::Delete(rows.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, ReadTableError> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_names_tables() {
        // Every ledger row key names its table; one that does not fails the page.
        let key = aruna_core::structs::storage::table_bucket::retirement_key(
            ("lake", "ns", "t"),
            1,
            [1; 16],
        );
        let mut page = LedgerTablesOperation::new("lake", None);
        page.first().unwrap();
        let rows = vec![(Key::from(key), Value::from(Vec::new()))];
        let named = page.next(IoResult::Page { rows, next: None });
        assert_eq!(
            named,
            Ok(Next::Done((vec![("ns".into(), "t".into())], None)))
        );
        let rows = vec![(Key::from(b"lake\0broken".to_vec()), Value::from(Vec::new()))];
        let broken = page.next(IoResult::Page { rows, next: None });
        assert!(
            matches!(broken, Err(ReadTableError::Unreadable(_))),
            "{broken:?}"
        );
    }

    #[test]
    fn cursors_stay_inside() {
        // A cursor that is no hex, or that points into another group's rows, is refused.
        let group = ulid::Ulid(7);
        let inside = hex::encode(aruna_core::structs::storage::table_bucket::group_key(
            group, "a",
        ));
        assert!(ListTablesOperation::new(Some(group), Some(&inside)).is_ok());
        let other = hex::encode(aruna_core::structs::storage::table_bucket::group_key(
            ulid::Ulid(8),
            "a",
        ));
        let refused = |cursor: &str| ListTablesOperation::new(Some(group), Some(cursor)).err();
        assert_eq!(refused(&other), Some(ReadTableError::BadCursor));
        assert_eq!(refused("zz"), Some(ReadTableError::BadCursor));
        assert_eq!(refused("abc"), Some(ReadTableError::BadCursor));
    }
}
