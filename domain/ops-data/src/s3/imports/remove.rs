//! Removes a backend import rule and its object rows; versions and bytes stay. A mark that
//! names a provider bucket also deletes that bucket while it is empty.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::ImportRuleError;
use super::overflow::{links_whole, rule_pages};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BUCKET_OVERFLOW_KEYSPACE, DELETE_CLAIM_KEYSPACE, IMPORT_COUNT_KEYSPACE,
    IMPORT_DISCOVERY_KEYSPACE, IMPORT_INTENT_KEYSPACE, IMPORT_PATTERN_KEYSPACE,
    IMPORT_REMOVAL_KEYSPACE, IMPORTED_OBJECT_KEYSPACE, RENAMED_ROW_KEYSPACE, S3_BUCKET_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, read_row, values};
use aruna_core::structs::identity::group_delete::check_group_write;
use aruna_core::structs::storage::backend_import::{
    BackendImport, ProviderCleanup, RemovalMark, WriteIntent, claim_key, import_key, object_prefix,
};
use aruna_core::structs::storage::blob::{BackendRef, BlobCleanupWork, VersionKey};
use aruna_core::structs::storage::group_backend::{BUCKET_DELETING, BUCKET_STATE, GroupStorage};
use aruna_core::structs::storage::overflow::{count_key, overflow_key};
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::groups::backends::{backend_key, record_writes};
use aruna_ops_identity::groups::fence::group_fence_key;
use ulid::Ulid;

const DELETE_PAGE: usize = 512;

/// Why the 1:1 link of a bucket whose storage has no shared bucket stays.
pub const ONLY_STORAGE: &str =
    "the bucket has no other storage, as its storage has no shared bucket; delete the bucket";

/// Why a link of a bucket that still holds files stays.
pub const LINKED_FILES: &str =
    "the bucket still holds files; delete or empty the bucket to end the link";

/// Why one of several provider buckets of a bucket stays.
pub const SEVERAL_BUCKETS: &str =
    "the bucket has several provider buckets, so one alone cannot go; delete the bucket";

type RemoveTurn = Result<Next<()>, ImportRuleError>;

type DropTurn = Result<Next<String>, ImportRuleError>;

type SettleTurn = Result<Next<()>, ImportRuleError>;

/// The rule goes in one transaction with a removal mark; its object rows follow in pages and
/// the mark goes last, so an interrupted removal resumes from the mark. Imported versions
/// remain readable, and the routing rule for the folder stays in place.
#[derive(Debug, PartialEq)]
pub struct RemoveImportOperation {
    /// `None` when resuming the rows of a rule that is already gone.
    group_id: Option<GroupId>,
    import_id: Ulid,
    state: RemoveState,
    /// The provider bucket the mark deletes.
    cleanup: Option<ProviderCleanup>,
    /// The rule's bucket, which the settlement of its unfinished moves names.
    bucket: Option<String>,
    /// The rows go first, then the write intents.
    space: &'static str,
    /// The intent rows that go once their settlements are queued.
    pending: Vec<(&'static str, Key)>,
    claims_queued: bool,
    /// The cleanup queue, where a purge planned the release of its files.
    releases: PrefixPages,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RemoveState {
    DropRule,
    ReadMark,
    Releases,
    Claims,
    Scan,
    Purge,
    QueueMoves,
    QueueClaims,
    Unmark,
    DropProvider,
    Settle,
}

impl Operation for RemoveImportOperation {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> RemoveTurn {
        match self.group_id {
            Some(group_id) => {
                let drop = DropRule::new(group_id, self.import_id);
                self.call(RemoveState::DropRule, IoCall::child(drop))
            }
            None => {
                let mark = read_row(IMPORT_REMOVAL_KEYSPACE, mark_key(self.import_id));
                self.call(RemoveState::ReadMark, mark)
            }
        }
    }

    fn next(&mut self, result: IoResult) -> RemoveTurn {
        match self.state {
            RemoveState::DropRule => {
                self.bucket = Some(result.child::<String, ImportRuleError>()??);
                self.next_releases()
            }
            RemoveState::ReadMark => self.mark_read(result.value()?),
            RemoveState::Releases => self.releases_read(result),
            RemoveState::Claims => self.claims_read(result.values()?),
            RemoveState::Scan => self.purge(result.page()?.0),
            RemoveState::Purge => {
                result.done()?;
                self.scan()
            }
            RemoveState::QueueMoves => {
                result.done()?;
                let deletes = std::mem::take(&mut self.pending);
                self.purge_rows(deletes)
            }
            RemoveState::QueueClaims => {
                result.done()?;
                self.claims_queued = true;
                self.rows_gone()
            }
            RemoveState::DropProvider => self.provider_dropped(result.event()?),
            RemoveState::Settle => {
                result.child::<(), ImportRuleError>()??;
                Ok(Next::Done(()))
            }
            RemoveState::Unmark => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl RemoveImportOperation {
    pub fn new(group_id: GroupId, import_id: Ulid) -> Self {
        Self::with_group(Some(group_id), import_id)
    }

    /// Deletes the remaining object rows of a removal that was interrupted.
    pub fn resume(import_id: Ulid) -> Self {
        Self::with_group(None, import_id)
    }

    fn with_group(group_id: Option<GroupId>, import_id: Ulid) -> Self {
        Self {
            group_id,
            import_id,
            state: RemoveState::ReadMark,
            cleanup: None,
            bucket: None,
            space: IMPORTED_OBJECT_KEYSPACE,
            pending: Vec::new(),
            claims_queued: false,
            releases: PrefixPages::new(BLOB_CLEANUP_KEYSPACE, Key::from(Vec::new()), DELETE_PAGE),
        }
    }

    fn call(&mut self, state: RemoveState, call: IoCall) -> RemoveTurn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn scan(&mut self) -> RemoveTurn {
        let page = IoCall::Page {
            space: self.space,
            prefix: object_prefix(self.import_id),
            after: None,
            limit: DELETE_PAGE,
        };
        self.call(RemoveState::Scan, page)
    }

    fn mark_read(&mut self, value: Option<Value>) -> RemoveTurn {
        if let Some(mark) = value.as_deref().map(RemovalMark::from_bytes).transpose()? {
            self.cleanup = mark.cleanup;
            self.bucket = Some(mark.bucket);
        }
        self.next_releases()
    }

    /// A purge releases its files after it ended and needs their rows for the ETag, so the rows
    /// and the provider bucket wait until each of these releases was tried once.
    fn releases_read(&mut self, result: IoResult) -> RemoveTurn {
        let mut claims = Vec::new();
        for (_, value) in self.releases.take(result)? {
            // The queue itself drops a row that nobody can read.
            if let Ok(BlobCleanupWork::ReleasePlanned {
                import_id,
                location,
                version,
                ..
            }) = BlobCleanupWork::from_bytes(&value)
                && import_id == self.import_id
            {
                claims.push((DELETE_CLAIM_KEYSPACE, claim_key(&location, &version)?));
            }
        }
        match claims.is_empty() {
            true => self.next_releases(),
            false => self.call(RemoveState::Claims, IoCall::Read(claims)),
        }
    }

    fn claims_read(&mut self, claims: Vec<Option<Value>>) -> RemoveTurn {
        if claims.iter().all(Option::is_some) {
            return self.next_releases();
        }
        match self.group_id {
            // The rule is gone; the schedule finishes its removal from the mark.
            Some(_) => Ok(Next::Then {
                output: (),
                calls: vec![IoCall::task(TaskEffect::ShortenTimer {
                    key: TaskKey::RunBackendImports,
                    after: std::time::Duration::ZERO,
                })],
            }),
            None => Err(ImportRuleError::Conflict(
                "purged files of the rule are not released yet".to_string(),
            )),
        }
    }

    fn next_releases(&mut self) -> RemoveTurn {
        match self.releases.done() {
            true => self.scan(),
            false => self.call(RemoveState::Releases, self.releases.call()),
        }
    }

    /// The rule's delete claims and moved-row records go with it, through the cleanup queue.
    fn queue_claims(&mut self) -> RemoveTurn {
        let id = self.import_id.to_bytes().to_vec();
        let works = [
            BlobCleanupWork::DropClaims {
                import_id: self.import_id,
            },
            BlobCleanupWork::DropRows {
                key_space: RENAMED_ROW_KEYSPACE.to_string(),
                prefix: id.clone(),
            },
        ];
        let mut writes = Vec::new();
        for (tag, work) in works.into_iter().enumerate() {
            let key = [&id[..], &[tag as u8]].concat().into();
            writes.push((BLOB_CLEANUP_KEYSPACE, key, work.to_bytes()?.into()));
        }
        self.call(RemoveState::QueueClaims, IoCall::Write(writes))
    }

    /// All rows are gone: the provider bucket is next, or the mark when there is none.
    fn rows_gone(&mut self) -> RemoveTurn {
        if let Some(cleanup) = self.cleanup.as_ref() {
            let drop = Effect::blob(BlobEffect::DeleteEmptyBucket {
                backend: BackendRef::Group(cleanup.backend_id),
                bucket: cleanup.bucket.clone(),
            });
            return self.call(RemoveState::DropProvider, drop.into());
        }
        let mark = (IMPORT_REMOVAL_KEYSPACE, mark_key(self.import_id));
        self.call(RemoveState::Unmark, IoCall::Delete(vec![mark]))
    }

    fn purge(&mut self, rows: Vec<(Key, Value)>) -> RemoveTurn {
        if rows.is_empty() {
            return match self.space {
                IMPORTED_OBJECT_KEYSPACE => {
                    self.space = IMPORT_INTENT_KEYSPACE;
                    self.scan()
                }
                IMPORT_INTENT_KEYSPACE => {
                    self.space = IMPORT_PATTERN_KEYSPACE;
                    self.scan()
                }
                _ if !self.claims_queued => self.queue_claims(),
                _ => self.rows_gone(),
            };
        }
        // A move's own intents are settled through the cleanup queue, which keeps each one.
        let settle = match self.space == IMPORT_INTENT_KEYSPACE {
            true => self.settlements(&rows)?,
            false => Vec::new(),
        };
        let deletes: Vec<_> = rows.into_iter().map(|(key, _)| (self.space, key)).collect();
        if settle.is_empty() {
            return self.purge_rows(deletes);
        }
        self.pending = deletes;
        self.call(RemoveState::QueueMoves, IoCall::Write(settle))
    }

    fn purge_rows(&mut self, deletes: Vec<(&'static str, Key)>) -> RemoveTurn {
        self.call(RemoveState::Purge, IoCall::Delete(deletes))
    }

    /// One `SettleMove` work per intent a move owns, keyed by the intent like a hand-over.
    fn settlements(
        &self,
        rows: &[(Key, Value)],
    ) -> Result<Vec<(&'static str, Key, Value)>, ImportRuleError> {
        let mut writes = Vec::new();
        for (key, value) in rows {
            let intent = WriteIntent::from_bytes(value)?;
            let Some(bucket) = self.bucket.as_deref().filter(|_| intent.mover.is_some()) else {
                continue;
            };
            let work = BlobCleanupWork::SettleMove {
                version: VersionKey::new(bucket, &intent.key, intent.version_id),
                intents: vec![(key.to_vec(), intent)],
            };
            writes.push((BLOB_CLEANUP_KEYSPACE, key.clone(), work.to_bytes()?.into()));
        }
        Ok(writes)
    }

    fn provider_dropped(&mut self, event: Event) -> RemoveTurn {
        let deleted = match event.into_blob() {
            Ok(BlobEvent::BucketDeleted { deleted }) => deleted,
            // The mark stays, so the schedule tries the provider bucket again.
            Ok(BlobEvent::Error(error)) => {
                return Err(ImportRuleError::Read(error.reason()));
            }
            _ => return Err(ImportRuleError::Unexpected("DropProvider")),
        };
        let cleanup = self.cleanup.clone();
        let cleanup = cleanup.ok_or(ImportRuleError::Unexpected("DropProvider"))?;
        let settle = SettleProvider {
            import_id: self.import_id,
            cleanup,
            deleted,
            step: SettleStep::Record,
        };
        self.call(RemoveState::Settle, IoCall::child(settle))
    }
}

/// Deletes the rule and stores its removal mark in one transaction. Outputs the rule's bucket.
#[derive(Debug, PartialEq)]
struct DropRule {
    group_id: GroupId,
    import_id: Ulid,
    step: DropStep,
    bucket: String,
    /// The group's rules, read only when the bucket has an overflow row.
    siblings: Option<PrefixPages>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DropStep {
    Rule,
    Storage,
    Siblings,
    Files,
    Delete,
    Mark,
}

impl Operation for DropRule {
    type Output = String;
    type Error = ImportRuleError;

    fn first(&mut self) -> DropTurn {
        let key = import_key(self.group_id, self.import_id);
        let reads = vec![
            (BACKEND_IMPORT_KEYSPACE, key),
            group_fence_key(self.group_id),
        ];
        self.call(DropStep::Rule, IoCall::Read(reads))
    }

    fn next(&mut self, result: IoResult) -> DropTurn {
        match self.step {
            DropStep::Rule => self.rule_read(values::<2>(result)?),
            DropStep::Storage => self.storage_read(values::<3>(result)?),
            DropStep::Siblings => self.siblings_read(result),
            DropStep::Files => self.files_read(result.page()?.0),
            DropStep::Delete => {
                result.done()?;
                self.write_mark()
            }
            DropStep::Mark => {
                result.done()?;
                Ok(Next::Done(std::mem::take(&mut self.bucket)))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl DropRule {
    fn new(group_id: GroupId, import_id: Ulid) -> Self {
        Self {
            group_id,
            import_id,
            step: DropStep::Rule,
            bucket: String::new(),
            siblings: None,
        }
    }

    fn call(&mut self, step: DropStep, call: IoCall) -> DropTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn rule_read(&mut self, [rule, fence]: [Option<Value>; 2]) -> DropTurn {
        check_group_write(fence.as_deref())?;
        let rule = rule.ok_or(ImportRuleError::NotFound)?;
        let rule = BackendImport::from_bytes(&rule)?;
        self.bucket = rule.bucket.clone();
        if rule.mapped_bucket().is_none() {
            return self.check_files();
        }
        // A 1:1 link may be the only storage its bucket has.
        let reads = vec![
            (STORAGE_BACKEND_KEYSPACE, backend_key(rule.backend_id)),
            (S3_BUCKET_KEYSPACE, rule.bucket.as_bytes().to_vec().into()),
            (
                BUCKET_OVERFLOW_KEYSPACE,
                overflow_key(self.group_id, &rule.bucket),
            ),
        ];
        self.call(DropStep::Storage, IoCall::Read(reads))
    }

    fn storage_read(&mut self, [storage, bucket, overflow]: [Option<Value>; 3]) -> DropTurn {
        let storage = storage
            .as_deref()
            .map(GroupStorage::from_bytes)
            .transpose()?;
        let shared =
            storage.is_none_or(|storage| !storage.splits() || storage.default_bucket().is_some());
        if bucket.is_some() && !shared {
            return Err(ImportRuleError::Conflict(ONLY_STORAGE.to_string()));
        }
        if overflow.is_none() {
            return self.check_files();
        }
        let pages = rule_pages(self.group_id);
        let page = pages.call();
        self.siblings = Some(pages);
        self.call(DropStep::Siblings, page)
    }

    /// New files go to only one of several provider buckets, so none of them ends alone.
    fn siblings_read(&mut self, result: IoResult) -> DropTurn {
        let pages = self.siblings.as_mut();
        let pages = pages.ok_or(ImportRuleError::Unexpected("Siblings"))?;
        for (_, value) in pages.take(result)? {
            let rule = BackendImport::from_bytes(&value)?;
            if rule.import_id != self.import_id && links_whole(&rule, &self.bucket) {
                return Err(ImportRuleError::Conflict(SEVERAL_BUCKETS.to_string()));
            }
        }
        match pages.done() {
            true => self.check_files(),
            false => Ok(Next::Call(pages.call())),
        }
    }

    /// A link ends with its bucket: one version row is enough to refuse.
    fn check_files(&mut self) -> DropTurn {
        let page = IoCall::Page {
            space: BLOB_VERSIONS_KEYSPACE,
            prefix: VersionKey::bucket_prefix(&self.bucket)?.into(),
            after: None,
            limit: 1,
        };
        self.call(DropStep::Files, page)
    }

    fn files_read(&mut self, rows: Vec<(Key, Value)>) -> DropTurn {
        if !rows.is_empty() {
            return Err(ImportRuleError::Conflict(LINKED_FILES.to_string()));
        }
        let key = import_key(self.group_id, self.import_id);
        // The discovery rules go with the rule.
        let mut deletes = [BACKEND_IMPORT_KEYSPACE, IMPORT_DISCOVERY_KEYSPACE]
            .map(|key_space| (key_space, key.clone()))
            .to_vec();
        // So do the limits of its bucket, with the count of its files.
        if self.siblings.is_some() {
            let limits = overflow_key(self.group_id, &self.bucket);
            deletes.push((BUCKET_OVERFLOW_KEYSPACE, limits));
            deletes.push((IMPORT_COUNT_KEYSPACE, count_key(self.import_id)));
        }
        self.call(DropStep::Delete, IoCall::Delete(deletes))
    }

    fn write_mark(&mut self) -> DropTurn {
        let mark = RemovalMark {
            bucket: self.bucket.clone(),
            cleanup: None,
        };
        let row = (
            IMPORT_REMOVAL_KEYSPACE,
            mark_key(self.import_id),
            mark.to_bytes()?.into(),
        );
        self.call(DropStep::Mark, IoCall::Write(vec![row]))
    }
}

/// Settles the storage record after its provider bucket was handled and drops the mark, in one
/// transaction. A deleted bucket leaves the record; one that still holds objects is `created`
/// again.
#[derive(Debug, PartialEq)]
struct SettleProvider {
    import_id: Ulid,
    cleanup: ProviderCleanup,
    deleted: bool,
    step: SettleStep,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SettleStep {
    Record,
    Write,
    Unmark,
}

impl Operation for SettleProvider {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> SettleTurn {
        let key = backend_key(self.cleanup.backend_id);
        self.call(SettleStep::Record, read_row(STORAGE_BACKEND_KEYSPACE, key))
    }

    fn next(&mut self, result: IoResult) -> SettleTurn {
        match self.step {
            SettleStep::Record => self.record_read(result.value()?),
            SettleStep::Write => {
                result.done()?;
                self.delete_mark()
            }
            SettleStep::Unmark => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl SettleProvider {
    fn call(&mut self, step: SettleStep, call: IoCall) -> SettleTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn delete_mark(&mut self) -> SettleTurn {
        let mark = (IMPORT_REMOVAL_KEYSPACE, mark_key(self.import_id));
        self.call(SettleStep::Unmark, IoCall::Delete(vec![mark]))
    }

    fn record_read(&mut self, value: Option<Value>) -> SettleTurn {
        let record = value
            .map(|value| GroupStorage::from_bytes(&value))
            .transpose()?;
        let bucket = &self.cleanup.bucket;
        let Some(mut record) =
            record.filter(|record| record.bucket_state(bucket) == Some(BUCKET_DELETING))
        else {
            return self.delete_mark();
        };
        let state = format!("{BUCKET_STATE}{bucket}");
        match self.deleted {
            true => record.public_config.remove(&state),
            false => record.public_config.insert(state, "created".to_string()),
        };
        let writes = record_writes(&record)?;
        self.call(SettleStep::Write, IoCall::Write(writes))
    }
}

fn mark_key(import_id: Ulid) -> Key {
    import_id.to_bytes().to_vec().into()
}

#[cfg(test)]
#[path = "remove_tests.rs"]
mod tests;
