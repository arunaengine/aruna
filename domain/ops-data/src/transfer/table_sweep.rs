//! One page of the node's table collection: the next table bucket after the cursor, every table
//! it holds or its ledger still names, each collected as the node with the default grace.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::query::GrantOwner;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::table_bucket::{TABLES_PREFIX, TableBucket, valid_name};
use aruna_core::types::{Key, PageRows};
use aruna_core::user::id::UserId;
use thiserror::Error;
use tracing::warn;

use crate::s3::bucket::commit::TableScope;
use crate::s3::bucket::table::{LedgerTables, LedgerTablesOperation, ReadTableError};
use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
};
use crate::transfer::collect::{
    CollectError, CollectReport, CollectTable, CollectTableOperation, DEFAULT_GRACE_MS,
};

/// How long the sweep waits after a full round over the node's table buckets.
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);
/// How long the sweep waits after a page that failed.
pub const SWEEP_RETRY: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Error, PartialEq)]
pub enum SweepTablesError {
    #[error("the table buckets could not be read: {0}")]
    Unreadable(String),
    /// A ledger row key names no table; the sweep never guesses past it.
    #[error("a table ledger row key does not decode")]
    Decoding,
}

fn unreadable(error: impl ToString) -> SweepTablesError {
    SweepTablesError::Unreadable(error.to_string())
}

impl From<IoError> for SweepTablesError {
    fn from(error: IoError) -> Self {
        unreadable(error)
    }
}

/// What one sweep page did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SweepOutcome {
    pub collected: usize,
    pub failed: usize,
    /// Another table bucket follows; the timer runs again at once from `next`.
    pub more: bool,
    pub next: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Registration,
    Bucket,
    Namespaces,
    Tables,
    Ledger,
    Collect(String, String),
}

/// Collects every table of the one table bucket after `cursor`.
#[derive(Clone, Debug, PartialEq)]
pub struct SweepTablesOperation {
    ids: (RealmId, NodeId),
    after: Option<Key>,
    step: Step,
    bucket: String,
    registration: Option<TableBucket>,
    scope: Option<TableScope>,
    namespaces: Vec<String>,
    folder: String,
    tables: BTreeSet<(String, String)>,
    outcome: SweepOutcome,
}

type Turn = Result<Next<SweepOutcome>, SweepTablesError>;

impl SweepTablesOperation {
    pub fn new(ids: (RealmId, NodeId), cursor: Option<Vec<u8>>) -> Self {
        Self {
            ids,
            after: cursor.map(Key::from),
            step: Step::Registration,
            bucket: String::new(),
            registration: None,
            scope: None,
            namespaces: Vec::new(),
            folder: String::new(),
            tables: BTreeSet::new(),
            outcome: SweepOutcome::default(),
        }
    }

    fn call(&mut self, step: Step, call: IoCall) -> Turn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn list(&mut self, step: Step, continuation: Option<ListContinuationToken>) -> Turn {
        let scope = self
            .scope
            .as_ref()
            .ok_or_else(|| unreadable("no bucket was read"))?;
        let list = ListBucketOperation::new(ListBucketInput {
            bucket: self.bucket.clone(),
            group_id: scope.info.group_id,
            continuation_token: continuation,
            max_keys: None,
            prefix: Some(self.folder.clone()),
            delimiter: Some("/".to_string()),
            start_after: None,
        });
        self.call(step, IoCall::child(list))
    }

    fn next_namespace(&mut self) -> Turn {
        let Some(namespace) = self.namespaces.pop() else {
            return self.ledger_page(None);
        };
        self.folder = format!("{TABLES_PREFIX}{namespace}/");
        self.list(Step::Tables, None)
    }

    fn ledger_page(&mut self, after: Option<Key>) -> Turn {
        let page = LedgerTablesOperation::new(&self.bucket, after);
        self.call(Step::Ledger, IoCall::child(page))
    }

    fn next_table(&mut self) -> Turn {
        let Some((namespace, table)) = self.tables.pop_first() else {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        };
        let scope = self
            .scope
            .clone()
            .ok_or_else(|| unreadable("no bucket was read"))?;
        let collect = CollectTableOperation::new(
            scope,
            CollectTable {
                namespace: namespace.clone(),
                table: table.clone(),
                grace_ms: DEFAULT_GRACE_MS,
                ids: self.ids,
            },
        );
        self.call(Step::Collect(namespace, table), IoCall::child(collect))
    }

    /// The names directly below the current folder, every page of them.
    fn listed(
        &mut self,
        result: IoResult,
    ) -> Result<(Vec<String>, Option<ListContinuationToken>), SweepTablesError> {
        let listed = result
            .child::<ListBucketResult, ListBucketError>()
            .map_err(unreadable)?;
        let listed = listed.map_err(unreadable)?;
        let names = listed.common_prefixes.iter();
        let names = names.filter_map(|name| name.strip_prefix(&self.folder)?.strip_suffix('/'));
        let names = names.filter(|name| valid_name(name)).map(str::to_string);
        Ok((names.collect(), listed.continuation_token))
    }
}

impl Operation for SweepTablesOperation {
    type Output = SweepOutcome;
    type Error = SweepTablesError;

    fn first(&mut self) -> Turn {
        let page = IoCall::Page {
            space: TABLE_BUCKET_KEYSPACE.to_string(),
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: 1,
        };
        self.call(Step::Registration, page)
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Registration) {
            Step::Registration => {
                let (rows, next): PageRows = result.page().map_err(unreadable)?;
                let Some((key, value)) = rows.into_iter().next() else {
                    return Ok(Next::Done(SweepOutcome::default()));
                };
                self.bucket = String::from_utf8(key.to_vec()).map_err(unreadable)?;
                self.registration = Some(TableBucket::from_bytes(&value).map_err(unreadable)?);
                self.outcome.more = next.is_some();
                self.outcome.next = self.outcome.more.then(|| key.to_vec());
                let read = GetBucketOperation::new(self.bucket.clone());
                self.call(Step::Bucket, IoCall::child(read))
            }
            Step::Bucket => {
                let info = match result
                    .child::<BucketInfo, GetBucketError>()
                    .map_err(unreadable)?
                {
                    Ok(info) => info,
                    // The bucket was deleted after its registration was read.
                    Err(GetBucketError::NotFound) => return self.next_table(),
                    Err(error) => return Err(unreadable(error)),
                };
                let registration = self.registration.take();
                let registration = registration.ok_or_else(|| unreadable("no registration"))?;
                let (realm_id, _) = self.ids;
                self.scope = Some(TableScope {
                    bucket: self.bucket.clone(),
                    info,
                    incarnation: registration.incarnation,
                    auth: AuthContext::new(UserId::nil(realm_id), realm_id),
                    owner: GrantOwner::Node,
                });
                self.folder = TABLES_PREFIX.to_string();
                self.list(Step::Namespaces, None)
            }
            Step::Namespaces => {
                let (names, continuation) = self.listed(result)?;
                self.namespaces.extend(names);
                match continuation {
                    Some(token) => self.list(Step::Namespaces, Some(token)),
                    None => self.next_namespace(),
                }
            }
            Step::Tables => {
                let (names, continuation) = self.listed(result)?;
                let namespace = self.folder.strip_prefix(TABLES_PREFIX).unwrap_or_default();
                let namespace = namespace.trim_end_matches('/').to_string();
                let tables = names.into_iter().map(|table| (namespace.clone(), table));
                self.tables.extend(tables);
                match continuation {
                    Some(token) => self.list(Step::Tables, Some(token)),
                    None => self.next_namespace(),
                }
            }
            Step::Ledger => match result.child::<LedgerTables, ReadTableError>()? {
                Ok((names, next)) => {
                    self.tables.extend(names);
                    match next {
                        Some(after) => self.ledger_page(Some(after)),
                        None => self.next_table(),
                    }
                }
                Err(ReadTableError::Unreadable(_)) => Err(SweepTablesError::Decoding),
                Err(error) => Err(unreadable(error)),
            },
            Step::Collect(namespace, table) => {
                let collected = result.child::<CollectReport, CollectError>();
                match collected.map_err(unreadable)? {
                    Ok(_) => self.outcome.collected += 1,
                    Err(error) => {
                        let bucket = &self.bucket;
                        warn!(%bucket, %namespace, %table, %error, "A table was not collected");
                        self.outcome.failed += 1;
                    }
                }
                self.next_table()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::calls::ChildOutcome;

    use super::*;

    fn ids() -> (RealmId, NodeId) {
        let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
        (RealmId::from_bytes([1; 32]), node)
    }

    fn registration() -> Vec<u8> {
        let realm = RealmId::from_bytes([1; 32]);
        let row = TableBucket {
            incarnation: 9,
            created_at_ms: 0,
            created_by: UserId::nil(realm),
        };
        row.to_bytes().unwrap()
    }

    #[test]
    fn pages_one_bucket() {
        // A page holds one bucket; another after it hands its cursor on, the last ends the round.
        let mut sweep = SweepTablesOperation::new(ids(), Some(b"lake".to_vec()));
        let Ok(Next::Call(IoCall::Page { after, limit, .. })) = sweep.first() else {
            panic!("expected the registration page")
        };
        assert_eq!((after.as_deref(), limit), (Some(&b"lake"[..]), 1));
        let rows = vec![(Key::from(b"lake2".to_vec()), registration().into())];
        let next = Some(Key::from(b"lake2".to_vec()));
        sweep.next(IoResult::Page { rows, next }).unwrap();
        assert!(sweep.outcome.more);
        // A bucket deleted meanwhile ends the page with nothing collected.
        let gone = Err::<BucketInfo, _>(GetBucketError::NotFound);
        let done = sweep.next(IoResult::Child(ChildOutcome::new(gone)));
        let Ok(Next::Done(outcome)) = done else {
            panic!("expected the page outcome, got {done:?}")
        };
        assert_eq!(outcome.next, Some(b"lake2".to_vec()));

        let mut last = SweepTablesOperation::new(ids(), None);
        last.first().unwrap();
        let done = last.next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        });
        assert_eq!(done, Ok(Next::Done(SweepOutcome::default())));
    }

    #[test]
    fn bad_keys_fail() {
        // A ledger key that names no table fails the page rather than being passed over.
        let mut sweep = SweepTablesOperation::new(ids(), None);
        sweep.bucket = "lake".to_string();
        sweep.step = Step::Ledger;
        let broken = Err::<LedgerTables, _>(ReadTableError::Unreadable("broken".into()));
        let turn = sweep.next(IoResult::Child(ChildOutcome::new(broken)));
        assert_eq!(turn, Err(SweepTablesError::Decoding));
    }
}
