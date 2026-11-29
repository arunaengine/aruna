//! The catalog changes of a table bucket that guard on a namespace marker or write the ledger:
//! creating a namespace or table, dropping a table, and dropping an empty namespace.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{TABLE_MARKER_KEYSPACE, TABLE_RETIREMENT_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::table_bucket::{
    RetirementEntry, TABLES_PREFIX, namespace_key, namespace_marker, pointer_key, valid_name,
};
use aruna_core::types::{GroupId, Key, Value};
use thiserror::Error;

use crate::s3::bucket::table::{ReadMarkerOperation, ReadTableError};
use crate::s3::object::delete::{DeleteObjectError, DeleteObjectOperation, DeleteObjectResult};
use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
};
use crate::s3::object::lookup::{FoundVersion, VersionLookup, VersionLookupError};
use crate::s3::object::put::{PutObjectError, PutObjectOperation, PutObjectResult};

#[derive(Debug, Error, PartialEq)]
pub enum CatalogError {
    #[error("namespace {0} does not exist")]
    NoNamespace(String),
    #[error("{0} exists already")]
    Exists(String),
    #[error("namespace {namespace} still holds table {table}")]
    NotEmpty { namespace: String, table: String },
    /// Another catalog change in the namespace or table came first; the caller retries.
    #[error("another change came first")]
    Raced,
    #[error("the catalog could not be read: {0}")]
    Unreadable(String),
    #[error(transparent)]
    Put(PutObjectError),
    #[error(transparent)]
    Delete(DeleteObjectError),
}

fn unreadable(error: impl ToString) -> CatalogError {
    CatalogError::Unreadable(error.to_string())
}

impl From<IoError> for CatalogError {
    fn from(error: IoError) -> Self {
        unreadable(error)
    }
}

/// Rows a fenced write requires as read, and the rows it records its version in.
#[derive(Debug, PartialEq)]
struct Fence {
    guards: Vec<(String, Key, Option<Value>)>,
    receipts: Vec<(String, Key)>,
}

/// The guard that the namespace marker still reads `marker`, and the receipt that advances it.
fn marker_fence(bucket: &str, namespace: &str, marker: Option<Value>) -> Fence {
    let key: Key = namespace_marker(bucket, namespace).into();
    let space = TABLE_MARKER_KEYSPACE.to_string();
    Fence {
        guards: vec![(space.clone(), key.clone(), marker)],
        receipts: vec![(space, key)],
    }
}

/// Whether a lookup found a live version; a failed read is never an answer.
fn live(result: IoResult) -> Result<bool, CatalogError> {
    match result
        .child::<FoundVersion, VersionLookupError>()
        .map_err(unreadable)?
    {
        Ok(_) => Ok(true),
        Err(
            VersionLookupError::NoSuchKey
            | VersionLookupError::NoSuchVersion
            | VersionLookupError::DeleteMarker,
        ) => Ok(false),
        Err(error) => Err(unreadable(error)),
    }
}

fn lookup(bucket: &str, key: String) -> IoCall {
    IoCall::child(VersionLookup::new(bucket.to_string(), key, None, false))
}

#[derive(Debug, PartialEq)]
enum CreateStep {
    Marker,
    Namespace,
    Put,
}

/// Creates a namespace file, or a table pointer inside a live namespace, create-only and guarded
/// on the namespace marker, so a namespace drop and a create never interleave.
#[derive(Debug, PartialEq)]
pub struct CreateTableOperation {
    bucket: String,
    namespace: String,
    /// The name the put creates, for its refusal.
    name: String,
    put: Option<PutObjectOperation>,
    needs_namespace: bool,
    marker: Option<Value>,
    step: CreateStep,
}

type CreateTurn = Result<Next<PutObjectResult>, CatalogError>;

impl CreateTableOperation {
    /// Creates the pointer `put` writes for `namespace.table`.
    pub fn new((bucket, namespace, table): (&str, &str, &str), put: PutObjectOperation) -> Self {
        Self {
            bucket: bucket.to_string(),
            namespace: namespace.to_string(),
            name: format!("{namespace}.{table}"),
            put: Some(put),
            needs_namespace: true,
            marker: None,
            step: CreateStep::Marker,
        }
    }

    /// Creates the namespace file `put` writes.
    pub fn namespace((bucket, namespace): (&str, &str), put: PutObjectOperation) -> Self {
        Self {
            name: format!("namespace {namespace}"),
            needs_namespace: false,
            ..Self::new((bucket, namespace, ""), put)
        }
    }

    fn put(&mut self) -> CreateTurn {
        let put = self
            .put
            .take()
            .ok_or_else(|| unreadable("the create already ran"))?;
        let fence = marker_fence(&self.bucket, &self.namespace, self.marker.take());
        let put = put.create_only().with_fence(fence.guards, fence.receipts);
        self.step = CreateStep::Put;
        Ok(Next::Call(IoCall::child(put)))
    }
}

impl Operation for CreateTableOperation {
    type Output = PutObjectResult;
    type Error = CatalogError;

    fn first(&mut self) -> CreateTurn {
        let read = ReadMarkerOperation::new(&self.bucket, &self.namespace);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        match self.step {
            CreateStep::Marker => {
                let marker = result.child::<Option<Value>, ReadTableError>();
                self.marker = marker.map_err(unreadable)?.map_err(unreadable)?;
                if !self.needs_namespace {
                    return self.put();
                }
                self.step = CreateStep::Namespace;
                Ok(Next::Call(lookup(
                    &self.bucket,
                    namespace_key(&self.namespace),
                )))
            }
            CreateStep::Namespace => match live(result)? {
                true => self.put(),
                false => Err(CatalogError::NoNamespace(self.namespace.clone())),
            },
            CreateStep::Put => match result.child::<PutObjectResult, PutObjectError>() {
                Ok(Ok(stored)) => Ok(Next::Done(stored)),
                Ok(Err(PutObjectError::ObjectExists | PutObjectError::SameObject(_))) => {
                    Err(CatalogError::Exists(self.name.clone()))
                }
                Ok(Err(PutObjectError::FenceTaken | PutObjectError::HeadChanged)) => {
                    Err(CatalogError::Raced)
                }
                Ok(Err(error)) => Err(CatalogError::Put(error)),
                Err(error) => Err(unreadable(error)),
            },
        }
    }
}

/// Drops a table by covering its pointer with the prepared `delete`, retiring the whole
/// incarnation in the same transaction; its files go only after the grace.
#[derive(Debug, PartialEq)]
pub struct DropTableOperation {
    bucket: String,
    entry: RetirementEntry,
    delete: Option<DeleteObjectOperation>,
    now_ms: u64,
    ids: IdMint,
}

impl DropTableOperation {
    pub fn new(bucket: &str, entry: RetirementEntry, delete: DeleteObjectOperation) -> Self {
        Self {
            bucket: bucket.to_string(),
            entry,
            delete: Some(delete),
            now_ms: 0,
            ids: IdMint::default(),
        }
    }
}

fn deleted(result: IoResult) -> Result<Next<DeleteObjectResult>, CatalogError> {
    match result.child::<DeleteObjectResult, DeleteObjectError>() {
        Ok(Ok(done)) => Ok(Next::Done(done)),
        Ok(Err(DeleteObjectError::FenceTaken | DeleteObjectError::VersionChanged)) => {
            Err(CatalogError::Raced)
        }
        Ok(Err(error)) => Err(CatalogError::Delete(error)),
        Err(error) => Err(unreadable(error)),
    }
}

impl Operation for DropTableOperation {
    type Output = DeleteObjectResult;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<DeleteObjectResult>, CatalogError> {
        let delete = self
            .delete
            .take()
            .ok_or_else(|| unreadable("the drop already ran"))?;
        let entry_id = self.ids.mint(self.now_ms).to_bytes();
        let row = (
            TABLE_RETIREMENT_KEYSPACE.to_string(),
            Key::from(self.entry.key(&self.bucket, entry_id)),
            Value::from(self.entry.to_bytes().map_err(unreadable)?),
        );
        Ok(Next::Call(IoCall::child(delete.with_rows(vec![row]))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<DeleteObjectResult>, CatalogError> {
        deleted(result)
    }
}

#[derive(Debug, PartialEq)]
enum DropStep {
    Marker,
    List,
    Pointer(String),
    Delete,
}

/// Drops an empty namespace with the prepared `delete`. The marker read first guards the
/// delete, so a table created meanwhile fails the drop, and a create after it finds none.
#[derive(Debug, PartialEq)]
pub struct DropNamespaceOperation {
    bucket: String,
    group_id: GroupId,
    namespace: String,
    delete: Option<DeleteObjectOperation>,
    marker: Option<Value>,
    tables: Vec<String>,
    step: DropStep,
}

type DropTurn = Result<Next<DeleteObjectResult>, CatalogError>;

impl DropNamespaceOperation {
    pub fn new(
        (bucket, group_id): (&str, GroupId),
        namespace: &str,
        delete: DeleteObjectOperation,
    ) -> Self {
        Self {
            bucket: bucket.to_string(),
            group_id,
            namespace: namespace.to_string(),
            delete: Some(delete),
            marker: None,
            tables: Vec::new(),
            step: DropStep::Marker,
        }
    }

    fn folder(&self) -> String {
        format!("{TABLES_PREFIX}{}/", self.namespace)
    }

    fn list(&mut self, continuation: Option<ListContinuationToken>) -> DropTurn {
        self.step = DropStep::List;
        let list = ListBucketOperation::new(ListBucketInput {
            bucket: self.bucket.clone(),
            group_id: self.group_id,
            continuation_token: continuation,
            max_keys: None,
            prefix: Some(self.folder()),
            delimiter: Some("/".to_string()),
            start_after: None,
        });
        Ok(Next::Call(IoCall::child(list)))
    }

    fn next_table(&mut self) -> DropTurn {
        let Some(table) = self.tables.pop() else {
            let delete = self
                .delete
                .take()
                .ok_or_else(|| unreadable("the drop already ran"))?;
            let fence = marker_fence(&self.bucket, &self.namespace, self.marker.take());
            self.step = DropStep::Delete;
            return Ok(Next::Call(IoCall::child(
                delete.with_fence(fence.guards, fence.receipts),
            )));
        };
        let pointer = pointer_key(&self.namespace, &table);
        self.step = DropStep::Pointer(table);
        Ok(Next::Call(lookup(&self.bucket, pointer)))
    }
}

impl Operation for DropNamespaceOperation {
    type Output = DeleteObjectResult;
    type Error = CatalogError;

    fn first(&mut self) -> DropTurn {
        let read = ReadMarkerOperation::new(&self.bucket, &self.namespace);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> DropTurn {
        match std::mem::replace(&mut self.step, DropStep::Delete) {
            DropStep::Marker => {
                let marker = result.child::<Option<Value>, ReadTableError>();
                self.marker = marker.map_err(unreadable)?.map_err(unreadable)?;
                self.list(None)
            }
            DropStep::List => {
                let listed = result.child::<ListBucketResult, ListBucketError>();
                let listed = listed.map_err(unreadable)?.map_err(unreadable)?;
                let folder = self.folder();
                let names = listed.common_prefixes.iter();
                let names = names.filter_map(|name| name.strip_prefix(&folder)?.strip_suffix('/'));
                self.tables
                    .extend(names.filter(|name| valid_name(name)).map(str::to_string));
                match listed.continuation_token {
                    Some(token) => self.list(Some(token)),
                    None => self.next_table(),
                }
            }
            DropStep::Pointer(table) => match live(result)? {
                true => Err(CatalogError::NotEmpty {
                    namespace: self.namespace.clone(),
                    table,
                }),
                false => self.next_table(),
            },
            DropStep::Delete => deleted(result),
        }
    }
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
