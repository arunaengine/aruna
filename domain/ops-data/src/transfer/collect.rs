//! Collects one table's unreferenced file versions: what live and recently retired metadata
//! reach stays, and each version page's other old versions are purged under the pointer head.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::BlobEvent;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::listing::{ListVersionsItem, ListVersionsResult};
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TABLES_PREFIX, TableClass, TablePointer, TableWrite, pointer_key,
    table_root,
};
use aruna_core::types::{Key, Value};
use thiserror::Error;

use crate::s3::bucket::commit::{CommitTableError, TableScope};
use crate::s3::bucket::table::{
    DropRetirementsOperation, HeadRowOperation, LedgerPage, ReadTableError, RetirementsOperation,
};
use crate::s3::object::delete::DeleteObjectError;
use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult};
use crate::s3::object::versions::{ListVersionsError, ListVersionsInput, ListVersionsOperation};
use crate::transfer::unpinned::{
    PurgeOutcome, PurgeVersionsError, PurgeVersionsInput, PurgeVersionsOperation,
};

/// The default reader and orphan grace: an append, a schema change or an expiry keeps the
/// files it replaced readable this long. No collection takes less than an hour.
pub const DEFAULT_GRACE_MS: u64 = 72 * 60 * 60 * 1000;
pub const MIN_GRACE_MS: u64 = 60 * 60 * 1000;
/// Pointer files are small JSON; a longer one is not a pointer.
const POINTER_BYTES: u64 = 64 << 10;

/// What one collection did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CollectReport {
    pub purged: usize,
    pub pinned: usize,
    pub retained: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum CollectError {
    /// A commit moved the pointer meanwhile; nothing after it was purged.
    #[error("the table changed during the collection; collect again")]
    Raced,
    /// A ledger row or the pointer does not decode; no entry is removed unread.
    #[error("the table ledger could not be decoded: {0}")]
    Decoding(String),
    #[error("a file the table reaches cannot be read: {0}")]
    Invalid(String),
    #[error("the collection may succeed later: {0}")]
    Retry(String),
}

fn retry(error: impl ToString) -> CollectError {
    CollectError::Retry(error.to_string())
}

impl From<IoError> for CollectError {
    fn from(error: IoError) -> Self {
        retry(error)
    }
}

impl From<CommitTableError> for CollectError {
    fn from(error: CommitTableError) -> Self {
        match error {
            CommitTableError::Conflict => Self::Raced,
            CommitTableError::Invalid(reason) => Self::Invalid(reason),
            other => Self::Retry(other.to_string()),
        }
    }
}

impl From<ReadTableError> for CollectError {
    fn from(error: ReadTableError) -> Self {
        match error {
            ReadTableError::Conversion(error) => Self::Decoding(error.to_string()),
            other => Self::Retry(other.to_string()),
        }
    }
}

/// The table to collect and the grace its retired and unreferenced files keep.
#[derive(Clone, Debug, PartialEq)]
pub struct CollectTable {
    pub namespace: String,
    pub table: String,
    pub grace_ms: u64,
    pub ids: (RealmId, NodeId),
}

/// What the retirement ledger keeps for one table, and its entries whose grace has passed.
#[derive(Debug, Default, PartialEq)]
pub struct Ledger {
    /// Replaced metadata in grace: it and everything it reaches stay.
    pub metadata: Vec<String>,
    /// Manifest lists a commit in grace expired.
    pub lists: Vec<String>,
    /// Roots of incarnations dropped in grace, kept whole.
    pub roots: Vec<String>,
    pub matured: Vec<Key>,
}

impl Ledger {
    /// Sorts one page of a table's entries: an entry keeps its files for the grace from the time
    /// it was retired, whatever age the files have.
    pub fn add(&mut self, rows: Vec<(Key, RetirementEntry)>, grace: Grace) {
        for (key, entry) in rows {
            if grace.now_ms.saturating_sub(entry.retired_at_ms) >= grace.grace_ms {
                self.matured.push(key);
                continue;
            }
            match entry.kind {
                RetiredKind::ReplacedMetadata => {
                    self.metadata.push(entry.metadata_location);
                    self.lists.extend(entry.removed_manifest_lists);
                }
                RetiredKind::DroppedTable => {
                    let root = table_root(&entry.namespace, &entry.table, &entry.table_uuid);
                    self.roots.push(root);
                }
            }
        }
    }
}

/// How long a collection keeps what it could take, and the time it judges at.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Grace {
    pub grace_ms: u64,
    pub now_ms: u64,
}

/// The versions one page gives up and how many of its versions stay.
#[derive(Debug, PartialEq)]
pub struct Selection {
    pub candidates: Vec<MembershipQuery>,
    pub retained: usize,
}

/// What a collection keeps whatever its age: the pointer head, the protected keys and every
/// key below a retired root still in grace.
pub struct Kept<'a> {
    pub pointer: &'a str,
    pub protected: &'a BTreeSet<String>,
    pub roots: &'a [String],
}

/// The versions to purge and how many stay: a version goes once it is older than the grace and
/// nothing keeps it. The current pointer head stays, live or a delete marker, so a dropped
/// table never comes back by promoting an older pointer.
pub fn select(items: Vec<ListVersionsItem>, kept: &Kept<'_>, grace: Grace) -> Selection {
    let mut candidates = Vec::new();
    let mut retained = 0;
    for item in items {
        let (key, version_id, latest, created) = match item {
            ListVersionsItem::Version {
                key,
                version_id,
                is_latest,
                created_at,
                ..
            }
            | ListVersionsItem::DeleteMarker {
                key,
                version_id,
                is_latest,
                created_at,
            } => (key, version_id, is_latest, created_at),
        };
        let created = created
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        // A grace of any length never wraps past the current time.
        let created_ms = u64::try_from(created.as_millis()).unwrap_or(u64::MAX);
        let young = created_ms.saturating_add(grace.grace_ms) > grace.now_ms;
        let keeps = match key == kept.pointer {
            true => latest,
            false => kept.protected.contains(&key),
        };
        let rooted = kept.roots.iter().any(|root| key.starts_with(root.as_str()));
        if keeps || rooted || young {
            retained += 1;
        } else {
            candidates.push(MembershipQuery { key, version_id });
        }
    }
    Selection {
        candidates,
        retained,
    }
}

#[derive(Debug, PartialEq)]
enum Step {
    Head,
    Pointer,
    Collect,
    Reach,
    Ledger,
    Retired,
    Versions,
    Purge,
    Drop,
}

/// Where a version listing goes on: after this version of this key.
#[derive(Debug, PartialEq)]
struct Cursor {
    key: String,
    version: Option<ulid::Ulid>,
}

/// Collects one table of a table bucket, also one dropped meanwhile, page by page.
#[derive(Debug, PartialEq)]
pub struct CollectTableOperation {
    scope: TableScope,
    collect: CollectTable,
    now_ms: u64,
    step: Step,
    /// The pointer head row as planned; a commit after it moves the row and fails every purge.
    head: Option<Value>,
    protected: BTreeSet<String>,
    ledger: Ledger,
    pending: VecDeque<String>,
    report: CollectReport,
    /// The unkept versions of the page before, purged once the next page is listed.
    held: Vec<MembershipQuery>,
    after: Option<Cursor>,
}

type Turn = Result<Next<CollectReport>, CollectError>;

impl CollectTableOperation {
    pub fn new(scope: TableScope, collect: CollectTable) -> Self {
        Self {
            scope,
            collect,
            now_ms: 0,
            step: Step::Head,
            head: None,
            protected: BTreeSet::new(),
            ledger: Ledger::default(),
            pending: VecDeque::new(),
            report: CollectReport::default(),
            held: Vec::new(),
            after: None,
        }
    }

    fn path(&self) -> String {
        let (namespace, table) = (&self.collect.namespace, &self.collect.table);
        format!("{TABLES_PREFIX}{namespace}/{table}/")
    }

    fn pointer(&self) -> String {
        pointer_key(&self.collect.namespace, &self.collect.table)
    }

    fn grace(&self) -> Grace {
        Grace {
            grace_ms: self.collect.grace_ms.max(MIN_GRACE_MS),
            now_ms: self.now_ms,
        }
    }

    fn call(&mut self, step: Step, call: IoCall) -> Turn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn read_pointer(&mut self) -> Turn {
        let (realm_id, node_id) = self.collect.ids;
        let get = GetObjectOperation::new(GetObjectInput {
            bucket: self.scope.bucket.clone(),
            key: self.pointer(),
            version_id: None,
            range: None,
            group_id: self.scope.info.group_id,
            user_identity: self.scope.auth.user_id,
            realm_id,
            node_id,
        });
        self.call(Step::Pointer, IoCall::child(get))
    }

    fn ledger_page(&mut self, after: Option<Key>) -> Turn {
        let (namespace, table) = (&self.collect.namespace, &self.collect.table);
        let rows = RetirementsOperation::new((&self.scope.bucket, namespace, table), after);
        self.call(Step::Ledger, IoCall::child(rows))
    }

    /// The files the next pending metadata reaches, or the version pages once none is left.
    fn next_reach(&mut self) -> Turn {
        let Some(location) = self.pending.pop_front() else {
            return self.versions(None);
        };
        let call = self.scope.files_call(&self.path(), &location, self.now_ms);
        self.call(Step::Retired, call)
    }

    fn versions(&mut self, after: Option<Cursor>) -> Turn {
        let (key_marker, version_id_marker) = match after {
            Some(cursor) => (Some(cursor.key), cursor.version),
            None => (None, None),
        };
        let list = ListVersionsOperation::new(ListVersionsInput {
            bucket: self.scope.bucket.clone(),
            prefix: Some(self.path()),
            delimiter: None,
            key_marker,
            version_id_marker,
            max_keys: None,
        });
        self.call(Step::Versions, IoCall::child(list))
    }

    /// Holds a page's unkept versions until the page after it is listed, so no purged version
    /// ever serves as the cursor of a listing; the held page of before is purged now.
    fn page_read(&mut self, page: ListVersionsResult) -> Turn {
        let next = (page.is_truncated)
            .then(|| {
                let version = page.next_version_marker;
                page.next_key_marker.map(|key| Cursor { key, version })
            })
            .flatten();
        let pointer = self.pointer();
        let roots = std::mem::take(&mut self.ledger.roots);
        let kept = Kept {
            pointer: &pointer,
            protected: &self.protected,
            roots: &roots,
        };
        let selection = select(page.items, &kept, self.grace());
        self.ledger.roots = roots;
        self.report.retained += selection.retained;
        let held = std::mem::replace(&mut self.held, selection.candidates);
        self.after = next;
        match held.is_empty() {
            true => self.go_on(),
            false => self.purge(held),
        }
    }

    /// Lists the next page, or once none is left purges the last held page and drops the
    /// matured ledger rows.
    fn go_on(&mut self) -> Turn {
        if let Some(cursor) = self.after.take() {
            return self.versions(Some(cursor));
        }
        let held = std::mem::take(&mut self.held);
        match held.is_empty() {
            true => self.drop_matured(),
            false => self.purge(held),
        }
    }

    /// Purges `candidates` under the pointer head fence.
    fn purge(&mut self, candidates: Vec<MembershipQuery>) -> Turn {
        let pointer = self.pointer();
        let head_key = BlobHeadKey::new(&self.scope.bucket, &pointer).to_bytes();
        let head_key = head_key.map_err(|error| CollectError::Decoding(error.to_string()))?;
        let (realm_id, node_id) = self.collect.ids;
        let purge = PurgeVersionsOperation::new(PurgeVersionsInput {
            realm_id,
            node_id,
            bucket: self.scope.bucket.clone(),
            info: self.scope.info.clone(),
            auth: self.scope.auth.clone(),
            candidates,
            fences: vec![(
                BLOB_HEAD_KEYSPACE.to_string(),
                head_key.into(),
                self.head.clone(),
            )],
            table: Some(TableWrite {
                class: TableClass::Teardown,
                incarnation: self.scope.incarnation,
            }),
        })
        .stop_on_failure();
        self.call(Step::Purge, IoCall::child(purge))
    }

    fn purged(
        &mut self,
        outcomes: Vec<(MembershipQuery, PurgeOutcome)>,
    ) -> Result<(), CollectError> {
        // A failed delete ends the pass before any ledger row goes, so the next pass retries.
        for (query, outcome) in outcomes {
            match outcome {
                PurgeOutcome::Purged => self.report.purged += 1,
                PurgeOutcome::Pinned => self.report.pinned += 1,
                PurgeOutcome::Failed(DeleteObjectError::FenceTaken) => {
                    return Err(CollectError::Raced);
                }
                PurgeOutcome::Failed(error) => {
                    return Err(retry(format!("{} was not purged: {error}", query.key)));
                }
            }
        }
        Ok(())
    }

    /// A matured row goes once its objects are purged; the next pass finds none of them.
    fn drop_matured(&mut self) -> Turn {
        let matured = std::mem::take(&mut self.ledger.matured);
        self.call(
            Step::Drop,
            IoCall::child(DropRetirementsOperation::new(matured)),
        )
    }
}

impl Operation for CollectTableOperation {
    type Output = CollectReport;
    type Error = CollectError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn {
        let head = HeadRowOperation::new(&self.scope.bucket, &self.pointer())?;
        self.call(Step::Head, IoCall::child(head))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Drop) {
            Step::Head => {
                let head = result
                    .child::<Option<Value>, ReadTableError>()
                    .map_err(retry)?;
                self.head = head?;
                self.read_pointer()
            }
            Step::Pointer => match result.child::<GetObjectResult, GetObjectError>() {
                Ok(Ok(read)) => {
                    let collect = BlobEffect::CollectStream {
                        blob: read.blob,
                        limit: Some(POINTER_BYTES),
                    };
                    self.call(Step::Collect, Effect::blob(collect).into())
                }
                Ok(Err(
                    GetObjectError::NoSuchKey
                    | GetObjectError::NoSuchVersion
                    | GetObjectError::DeleteMarker,
                )) => self.ledger_page(None),
                Ok(Err(error)) => Err(retry(error)),
                Err(error) => Err(retry(error)),
            },
            Step::Collect => {
                let bytes = match result.blob().map_err(retry)? {
                    BlobEvent::StreamCollected { bytes: Ok(bytes) } => bytes,
                    BlobEvent::StreamCollected { bytes: Err(reason) } => return Err(retry(reason)),
                    other => return Err(CollectError::Decoding(format!("{other:?}"))),
                };
                let live = TablePointer::from_json(&bytes);
                let live = live.map_err(|error| CollectError::Decoding(error.to_string()))?;
                let call =
                    self.scope
                        .files_call(&self.path(), &live.metadata_location, self.now_ms);
                self.call(Step::Reach, call)
            }
            Step::Reach => {
                let reached = self.scope.files_read(&self.path(), result)?;
                self.protected.extend(reached);
                self.ledger_page(None)
            }
            Step::Ledger => {
                let page = result
                    .child::<LedgerPage, ReadTableError>()
                    .map_err(retry)?;
                let (rows, next) = page?;
                let grace = self.grace();
                self.ledger.add(rows, grace);
                if let Some(after) = next {
                    return self.ledger_page(Some(after));
                }
                let lists = self.ledger.lists.iter();
                let lists = lists.filter_map(|list| self.scope.key_of(list).map(str::to_string));
                self.protected.extend(lists.collect::<Vec<_>>());
                self.pending = self.ledger.metadata.drain(..).collect();
                self.next_reach()
            }
            Step::Retired => {
                let reached = self.scope.files_read(&self.path(), result)?;
                self.protected.extend(reached);
                self.next_reach()
            }
            Step::Versions => {
                let page = result.child::<ListVersionsResult, ListVersionsError>();
                self.page_read(page.map_err(retry)?.map_err(retry)?)
            }
            Step::Purge => {
                let outcomes =
                    result.child::<Vec<(MembershipQuery, PurgeOutcome)>, PurgeVersionsError>();
                self.purged(outcomes.map_err(retry)?.map_err(retry)?)?;
                self.go_on()
            }
            Step::Drop => {
                let dropped = result.child::<(), ReadTableError>().map_err(retry)?;
                dropped?;
                Ok(Next::Done(std::mem::take(&mut self.report)))
            }
        }
    }
}

#[cfg(test)]
#[path = "collect_tests.rs"]
mod tests;
