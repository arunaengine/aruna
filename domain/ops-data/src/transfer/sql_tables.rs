//! Admits the tables of one bucket a statement reads: each named key or every object below a
//! prefix, listed in full and authorized for the caller file by file.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::query::{
    FileCompression, FileFormat, IcebergInput, InputFile, InputTable, ReadReach,
};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BucketInfo, ensure_confined_path, object_permission_path,
};
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use thiserror::Error;

use super::readable::{ReadableBucketOperation, ReadableError};
use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
};

#[derive(Debug, Error, PartialEq)]
pub enum AdmitTablesError {
    #[error(transparent)]
    Bucket(#[from] ReadableError),
    #[error(
        "a folder of a distributed bucket is no table, as this node lists only its own part of \
         the files; name each file as a table"
    )]
    Distributed,
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Authorize(AuthorizeError),
    #[error("the tables could not be listed: {0}")]
    Storage(String),
}

impl From<IoError> for AdmitTablesError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.to_string())
    }
}

/// What one table name of a statement binds.
#[derive(Clone, Debug, PartialEq)]
pub enum TableInput {
    /// One key as it is, at a version or the current one.
    Key {
        key: String,
        version_id: Option<String>,
    },
    /// Every object below `prefix`, read as `format` with its own compression.
    Prefix { prefix: String, format: FileFormat },
    /// An Iceberg table the catalog resolved and authorized, and its table root.
    Iceberg { input: IcebergInput, root: String },
}

/// The tables of one bucket a statement may read, with the reach of its worker grant.
#[derive(Debug, PartialEq)]
pub struct AdmittedTables {
    pub info: BucketInfo,
    pub incarnation: u128,
    pub tables: Vec<InputTable>,
    pub keys: Vec<ReadReach>,
}

/// Admits every table in name order; a prefix lists all its pages before any file is allowed.
#[derive(Debug, PartialEq)]
pub struct AdmitTablesOperation {
    auth: AuthContext,
    ids: (RealmId, NodeId),
    bucket: String,
    pending: VecDeque<(String, TableInput)>,
    current: Option<Admitting>,
    /// The files of the current table still to authorize.
    unchecked: VecDeque<String>,
    prefix: Option<(String, FileFormat)>,
    scope: Option<(BucketInfo, u128)>,
    tables: Vec<InputTable>,
    keys: Vec<ReadReach>,
    step: Step,
}

#[derive(Debug, PartialEq)]
enum Step {
    Bucket,
    List,
    Allow,
}

/// The table being admitted: its name and its files so far.
#[derive(Debug, PartialEq)]
struct Admitting {
    alias: String,
    files: Vec<InputFile>,
}

type Turn = Result<Next<AdmittedTables>, AdmitTablesError>;

impl Operation for AdmitTablesOperation {
    type Output = AdmittedTables;
    type Error = AdmitTablesError;

    fn first(&mut self) -> Turn {
        if self.scope.is_some() {
            return self.next_table();
        }
        let read = ReadableBucketOperation::new(self.bucket.clone());
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.step {
            Step::Bucket => {
                self.scope = Some(result.child::<(BucketInfo, u128), ReadableError>()??);
                self.next_table()
            }
            Step::List => {
                let page = result.child::<ListBucketResult, ListBucketError>()?;
                let page = page.map_err(|error| AdmitTablesError::Storage(error.to_string()))?;
                self.listed(page)
            }
            Step::Allow => {
                let allowed = result.child::<(), AuthorizeError>()?;
                allowed.map_err(AdmitTablesError::Authorize)?;
                self.allow_next()
            }
        }
    }
}

impl AdmitTablesOperation {
    pub fn new(
        auth: &AuthContext,
        ids: (RealmId, NodeId),
        bucket: &str,
        tables: BTreeMap<String, TableInput>,
    ) -> Self {
        Self {
            auth: auth.clone(),
            ids,
            bucket: bucket.to_string(),
            pending: tables.into_iter().collect(),
            current: None,
            unchecked: VecDeque::new(),
            prefix: None,
            scope: None,
            tables: Vec::new(),
            keys: Vec::new(),
            step: Step::Bucket,
        }
    }

    fn group(&self) -> Result<ulid::Ulid, AdmitTablesError> {
        let scope = self.scope.as_ref().ok_or(IoError::Unfinished)?;
        Ok(scope.0.group_id)
    }

    /// Admits the bucket's tables with the bucket and incarnation the caller read already.
    pub fn with_scope(mut self, scope: (BucketInfo, u128)) -> Self {
        self.scope = Some(scope);
        self
    }

    /// Takes the resolved Iceberg tables in turn and starts the next table that needs a read,
    /// or answers once every table is admitted.
    fn next_table(&mut self) -> Turn {
        loop {
            let Some((alias, input)) = self.pending.pop_front() else {
                let (info, incarnation) = self.scope.take().ok_or(IoError::Unfinished)?;
                return Ok(Next::Done(AdmittedTables {
                    info,
                    incarnation,
                    tables: std::mem::take(&mut self.tables),
                    keys: std::mem::take(&mut self.keys),
                }));
            };
            match input {
                TableInput::Iceberg { input, root } => {
                    self.keys.push(ReadReach::Folder(root));
                    self.tables.push(InputTable {
                        alias,
                        files: Vec::new(),
                        iceberg: Some(input),
                    });
                }
                TableInput::Key { key, version_id } => {
                    let file = input_file(&self.bucket, &key, version_id)?;
                    let files = vec![file];
                    self.current = Some(Admitting { alias, files });
                    self.unchecked = VecDeque::from([key]);
                    return self.allow_next();
                }
                TableInput::Prefix { prefix, format } => {
                    let scope = self.scope.as_ref().ok_or(IoError::Unfinished)?;
                    if scope.0.distribution.is_some() {
                        return Err(AdmitTablesError::Distributed);
                    }
                    let files = Vec::new();
                    self.current = Some(Admitting { alias, files });
                    self.prefix = Some((prefix, format));
                    return self.list(None);
                }
            }
        }
    }

    fn list(&mut self, continuation: Option<ListContinuationToken>) -> Turn {
        let prefix = self.prefix.as_ref().map(|(prefix, _)| prefix.clone());
        let list = ListBucketOperation::new(ListBucketInput {
            bucket: self.bucket.clone(),
            group_id: self.group()?,
            continuation_token: continuation,
            max_keys: None,
            prefix,
            delimiter: None,
            start_after: None,
        });
        self.step = Step::List;
        Ok(Next::Call(IoCall::child(list)))
    }

    /// Takes one listed page; once the last is in, the files take one compression.
    fn listed(&mut self, page: ListBucketResult) -> Turn {
        let (prefix, format) = self.prefix.clone().ok_or(IoError::Unfinished)?;
        let files = &mut self.current.as_mut().ok_or(IoError::Unfinished)?.files;
        for object in page.objects {
            let key = object.head.key;
            if key.ends_with('/')
                && object
                    .location
                    .as_ref()
                    .map(|location| location.blob_size)
                    .or_else(|| {
                        object
                            .source_metadata
                            .as_ref()
                            .map(|metadata| metadata.content_length)
                    })
                    == Some(0)
            {
                continue;
            }
            let compression = match FileFormat::of_key(&key) {
                Some((found, compression)) if found == format => compression,
                _ => FileCompression::None,
            };
            files.push(InputFile {
                bucket: self.bucket.clone(),
                key,
                version_id: None,
                format,
                compression,
            });
        }
        if page.continuation_token.is_some() {
            return self.list(page.continuation_token);
        }
        self.prefix = None;
        let first = files.first().map(|file| file.compression);
        let Some(first) = first else {
            return Err(invalid(format!("no object is below `{prefix}`")));
        };
        if files.iter().any(|file| file.compression != first) {
            return Err(invalid(format!(
                "the objects below `{prefix}` mix compressions; name one kind per table"
            )));
        }
        self.unchecked = files.iter().map(|file| file.key.clone()).collect();
        self.allow_next()
    }

    /// Authorizes the caller's read of the next file of the table, then takes the table.
    fn allow_next(&mut self) -> Turn {
        let Some(key) = self.unchecked.pop_front() else {
            let Admitting { alias, files } = self.current.take().ok_or(IoError::Unfinished)?;
            let reach = files.iter().map(|file| ReadReach::File(file.key.clone()));
            self.keys.extend(reach);
            self.tables.push(InputTable {
                alias,
                files,
                iceberg: None,
            });
            return self.next_table();
        };
        let (realm, node) = self.ids;
        let path = object_permission_path(realm, self.group()?, node, &self.bucket, &key);
        let check = AuthorizeOperation::new(
            realm,
            &self.auth,
            &path,
            &Permission::READ,
            PolicyRequestExtras::rest(),
        );
        self.step = Step::Allow;
        Ok(Next::Call(IoCall::child(check)))
    }
}

/// One named key as the worker reads it: a valid key of a supported format.
pub fn input_file(
    bucket: &str,
    key: &str,
    version_id: Option<String>,
) -> Result<InputFile, AdmitTablesError> {
    if key.is_empty() || ensure_confined_path(Path::new(key)).is_err() {
        return Err(invalid("the key is not a valid object key"));
    }
    let (format, compression) = FileFormat::of_key(key).ok_or_else(|| {
        invalid(format!(
            "`{key}` names no supported format: .parquet, .arrow, .csv, .tsv, .jsonl or \
             .xlsx, text optionally .gz or .zst"
        ))
    })?;
    Ok(InputFile {
        bucket: bucket.to_string(),
        key: key.to_string(),
        version_id,
        format,
        compression,
    })
}

fn invalid(message: impl Into<String>) -> AdmitTablesError {
    AdmitTablesError::Invalid(message.into())
}

#[cfg(test)]
#[path = "sql_tables_tests.rs"]
mod tests;
