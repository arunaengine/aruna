//! Reads the table bucket registration of a bucket, which admits table writes and binds them to
//! the bucket incarnation, and lists the table buckets of a group page by page.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{S3_BUCKET_KEYSPACE, TABLE_BUCKET_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, TableBucket, bucket_key, namespace_key, namespace_marker,
};
use aruna_core::types::{GroupId, Key, Value};
use thiserror::Error;

use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
};
use crate::s3::object::lookup::{FoundVersion, VersionLookup, VersionLookupError};

/// Registrations one listing page reads; markers between them are skipped.
const PAGE_ROWS: usize = 256;

#[derive(Debug, Error, PartialEq)]
pub enum ReadTableError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("the table bucket could not be read: {0}")]
    Unreadable(String),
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

/// One page of a group's table buckets, by name, after a cursor; the next cursor if any is left.
#[derive(Debug, PartialEq)]
pub struct ListTablesOperation {
    group_id: GroupId,
    after: Option<Key>,
    /// Whether the page is read and its buckets are being read.
    paged: bool,
    rows: Vec<(String, TableBucket)>,
    next: Option<Key>,
}

/// The table buckets of one page and the cursor of the next.
pub type TablePage = (Vec<(String, TableBucket)>, Option<String>);

impl ListTablesOperation {
    /// Lists after `cursor`, a cursor an earlier page returned; a malformed one starts over.
    pub fn new(group_id: GroupId, cursor: Option<&str>) -> Self {
        Self {
            group_id,
            after: cursor.and_then(cursor_key).map(Key::from),
            paged: false,
            rows: Vec::new(),
            next: None,
        }
    }
}

/// A page cursor as hex text, since a marker key between registrations holds a zero byte.
fn key_cursor(key: &[u8]) -> String {
    key.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn cursor_key(cursor: &str) -> Option<Vec<u8>> {
    let pairs = cursor.as_bytes().chunks(2);
    let bytes = pairs.map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok());
    bytes
        .collect::<Option<Vec<u8>>>()
        .filter(|_| cursor.len().is_multiple_of(2))
}

impl Operation for ListTablesOperation {
    type Output = TablePage;
    type Error = ReadTableError;

    fn first(&mut self) -> Result<Next<TablePage>, ReadTableError> {
        Ok(Next::Call(IoCall::Page {
            space: TABLE_BUCKET_KEYSPACE.to_string(),
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: PAGE_ROWS,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<TablePage>, ReadTableError> {
        if !self.paged {
            self.paged = true;
            let (rows, next) = result.page()?;
            self.next = next;
            for (key, value) in rows.iter().filter(|(key, _)| !key.contains(&0)) {
                let name = String::from_utf8_lossy(key).into_owned();
                self.rows.push((name, TableBucket::from_bytes(value)?));
            }
            if self.rows.is_empty() {
                let next = self.next.take().map(|key| key_cursor(&key));
                return Ok(Next::Done((Vec::new(), next)));
            }
            let reads = (self.rows.iter())
                .map(|(name, _)| (S3_BUCKET_KEYSPACE.to_string(), name.as_bytes().into()));
            return Ok(Next::Call(IoCall::Read(reads.collect())));
        }
        let buckets = result.values()?;
        let rows = std::mem::take(&mut self.rows).into_iter().zip(buckets);
        let mut owned = Vec::new();
        for ((name, row), bucket) in rows {
            let info = bucket
                .map(|value| BucketInfo::from_bytes(&value))
                .transpose()?;
            if info.is_some_and(|info| info.group_id == self.group_id) {
                owned.push((name, row));
            }
        }
        let next = self.next.take().map(|key| key_cursor(&key));
        Ok(Next::Done((owned, next)))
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
        let space = TABLE_BUCKET_KEYSPACE.to_string();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip() {
        let marker = aruna_core::structs::storage::table_bucket::namespace_marker("tables", "ns");
        assert_eq!(cursor_key(&key_cursor(&marker)), Some(marker));
        assert_eq!(cursor_key("abc"), None);
        assert_eq!(cursor_key("zz"), None);
    }
}
