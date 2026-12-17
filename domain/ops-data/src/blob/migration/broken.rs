//! Runs the queued storage checks of buckets and lists the broken versions found.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BROKEN_VERSION_KEYSPACE, CHECK_QUEUE_KEYSPACE, STORAGE_CHECK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer, VersionKey};
use aruna_core::structs::storage::broken::{BrokenVersion, StorageCheck};
use aruna_core::types::{Key, Value};

use super::check::{CheckOutcome, CheckVersionError, CheckVersionOperation};
use super::drain::{BUCKET_PAGE, MIGRATION_CONTINUE, MIGRATION_PAGE};
use super::shared::MigrationError;
use crate::replication::managed_read::LocalUserOperation;

type Turn<T> = Result<Next<T>, MigrationError>;

/// One page of a bucket's broken versions and the key the next page starts after.
pub type BrokenPage = (Vec<(VersionKey, BrokenVersion)>, Option<Key>);

/// Advances the unfinished checks at the head of the queue by one page each. Outputs when the
/// task must run again.
#[derive(Debug, PartialEq)]
pub struct ProcessChecksOperation {
    step: ChecksStep,
    buckets: VecDeque<Key>,
    next: Option<Duration>,
    /// The realm this node serves, whose config tells whether it is a User node.
    realm: Option<RealmId>,
    device: Option<bool>,
}

#[derive(Debug, PartialEq)]
enum ChecksStep {
    Queue,
    Record(String),
    Role(String, StorageCheck),
    Page,
}

impl Operation for ProcessChecksOperation {
    type Output = Option<Duration>;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<Option<Duration>> {
        Ok(Next::Call(IoCall::Page {
            space: CHECK_QUEUE_KEYSPACE,
            prefix: empty_prefix(),
            after: None,
            limit: BUCKET_PAGE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<Duration>> {
        match std::mem::replace(&mut self.step, ChecksStep::Page) {
            ChecksStep::Queue => {
                let (rows, more) = result.page()?;
                self.next = more.map(|_| MIGRATION_CONTINUE);
                self.buckets = rows.into_iter().map(|(key, _)| key).collect();
                self.next_bucket()
            }
            ChecksStep::Record(bucket) => match decode_check(result.value()?)? {
                Some(record) if record.finished_at_ms.is_none() => self.check_page(bucket, record),
                _ => self.next_bucket(),
            },
            ChecksStep::Role(bucket, record) => {
                // A role that cannot be read counts as a server's, as for a routed read.
                self.device = Some(result.child::<bool, IoError>()?.unwrap_or(false));
                self.check_page(bucket, record)
            }
            ChecksStep::Page => {
                if result.child::<bool, MigrationError>()?? {
                    self.next = Some(MIGRATION_CONTINUE);
                }
                self.next_bucket()
            }
        }
    }
}

impl ProcessChecksOperation {
    pub fn new(realm: Option<RealmId>) -> Self {
        Self {
            step: ChecksStep::Queue,
            buckets: VecDeque::new(),
            next: None,
            realm,
            device: None,
        }
    }

    fn next_bucket(&mut self) -> Turn<Option<Duration>> {
        let Some(key) = self.buckets.pop_front() else {
            return Ok(Next::Done(self.next));
        };
        let bucket = String::from_utf8(key.to_vec()).map_err(MigrationError::failed)?;
        let read = read_row(STORAGE_CHECK_KEYSPACE, bucket.as_bytes().to_vec());
        self.step = ChecksStep::Record(bucket);
        Ok(Next::Call(read))
    }

    /// Checks one page of `bucket` once this node's role is known.
    fn check_page(&mut self, bucket: String, record: StorageCheck) -> Turn<Option<Duration>> {
        let device = match (self.device, self.realm) {
            (Some(device), _) => device,
            (None, None) => false,
            (None, Some(realm)) => {
                self.step = ChecksStep::Role(bucket, record);
                let role = LocalUserOperation::new(realm);
                return Ok(Next::Call(IoCall::child(role)));
            }
        };
        let page = CheckPageOperation::new(bucket, record, device);
        Ok(Next::Call(IoCall::child(page)))
    }
}

impl Default for ProcessChecksOperation {
    fn default() -> Self {
        Self::new(None)
    }
}

/// Reads the progress of the check of `bucket`.
#[derive(Debug, PartialEq)]
pub struct ReadCheckOperation {
    bucket: String,
}

impl Operation for ReadCheckOperation {
    type Output = Option<StorageCheck>;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<Option<StorageCheck>> {
        let key = self.bucket.as_bytes().to_vec();
        Ok(Next::Call(read_row(STORAGE_CHECK_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<StorageCheck>> {
        Ok(Next::Done(decode_check(result.value()?)?))
    }
}

impl ReadCheckOperation {
    pub fn new(bucket: &str) -> Self {
        Self {
            bucket: bucket.to_string(),
        }
    }
}

/// Lists one page of a bucket's broken versions after `after`.
#[derive(Debug, PartialEq)]
pub struct ListBrokenOperation {
    bucket: String,
    after: Option<Key>,
    limit: usize,
}

impl Operation for ListBrokenOperation {
    type Output = BrokenPage;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<BrokenPage> {
        let page = broken_page(&self.bucket, self.after.take(), self.limit)?;
        Ok(Next::Call(page))
    }

    fn next(&mut self, result: IoResult) -> Turn<BrokenPage> {
        let (rows, next) = result.page()?;
        Ok(Next::Done((broken_rows(rows)?.into(), next)))
    }
}

impl ListBrokenOperation {
    pub fn new(bucket: &str, after: Option<Key>, limit: usize) -> Self {
        Self {
            bucket: bucket.to_string(),
            after,
            limit,
        }
    }
}

/// Whether `key` names the current version of its object.
#[derive(Debug, PartialEq)]
pub struct IsCurrentOperation {
    key: VersionKey,
}

impl Operation for IsCurrentOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        let head = BlobHeadKey::new(self.key.bucket.clone(), self.key.key.clone());
        Ok(Next::Call(read_row(BLOB_HEAD_KEYSPACE, head.to_bytes()?)))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        let current = match result.value()? {
            Some(value) => {
                CurrentVersionPointer::from_bytes(value.as_ref())?.version_id == self.key.version_id
            }
            None => false,
        };
        Ok(Next::Done(current))
    }
}

impl IsCurrentOperation {
    pub fn new(key: &VersionKey) -> Self {
        Self { key: key.clone() }
    }
}

/// Checks one page of current versions and stores the progress. Outputs whether more remain.
#[derive(Debug, PartialEq)]
struct CheckPageOperation {
    bucket: String,
    record: StorageCheck,
    now_ms: u64,
    step: PageStep,
    heads: VecDeque<(Key, Value)>,
    more: bool,
    device: bool,
}

#[derive(Debug, PartialEq)]
enum PageStep {
    Heads,
    Version,
    Store,
}

impl Operation for CheckPageOperation {
    type Output = bool;
    type Error = MigrationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<bool> {
        let prefix = BlobHeadKey::bucket_prefix(&self.bucket)?.into();
        Ok(Next::Call(IoCall::Page {
            space: BLOB_HEAD_KEYSPACE,
            prefix,
            after: self.record.cursor.clone().map(Into::into),
            limit: MIGRATION_PAGE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            PageStep::Heads => {
                let (heads, next) = result.page()?;
                self.heads = heads.into();
                self.more = next.is_some();
                self.next_head()
            }
            PageStep::Version => {
                match result.child::<CheckOutcome, CheckVersionError>()? {
                    Ok(CheckOutcome::Broken(_)) => self.record.broken += 1,
                    Ok(_) => {}
                    Err(error) => {
                        self.record.failed += 1;
                        tracing::warn!(bucket = %self.bucket, %error, "Failed to check a version");
                    }
                }
                self.record.checked += 1;
                self.next_head()
            }
            PageStep::Store => {
                result.child::<(), MigrationError>()??;
                Ok(Next::Done(self.more))
            }
        }
    }
}

impl CheckPageOperation {
    fn new(bucket: String, record: StorageCheck, device: bool) -> Self {
        Self {
            bucket,
            record,
            now_ms: 0,
            step: PageStep::Heads,
            heads: VecDeque::new(),
            more: false,
            device,
        }
    }

    fn next_head(&mut self) -> Turn<bool> {
        let Some((key, value)) = self.heads.pop_front() else {
            if !self.more {
                self.record.finished_at_ms = Some(self.now_ms);
            }
            let store = StoreCheckOperation::new(&self.bucket, self.record.clone());
            self.step = PageStep::Store;
            return Ok(Next::Call(IoCall::child(store)));
        };
        self.record.cursor = Some(key.to_vec());
        let head = BlobHeadKey::from_bytes(key.as_ref())?;
        let pointer = CurrentVersionPointer::from_bytes(value.as_ref())?;
        let version = VersionKey::new(head.bucket, head.key, pointer.version_id);
        self.step = PageStep::Version;
        let check = CheckVersionOperation::new(version, self.now_ms);
        let check = match self.device {
            true => check.for_device(),
            false => check,
        };
        Ok(Next::Call(IoCall::child(check)))
    }
}

/// Stores the progress unless a newer check replaced it; a finished check leaves the queue.
#[derive(Debug, PartialEq)]
struct StoreCheckOperation {
    key: Key,
    record: StorageCheck,
    step: StoreStep,
}

#[derive(Debug, PartialEq)]
enum StoreStep {
    Current,
    Written,
    Left,
}

impl Operation for StoreCheckOperation {
    type Output = ();
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<()> {
        Ok(Next::Call(read_row(
            STORAGE_CHECK_KEYSPACE,
            self.key.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match self.step {
            StoreStep::Current => {
                let stored = decode_check(result.value()?)?;
                let started = self.record.started_at_ms;
                if stored.is_none_or(|stored| stored.started_at_ms != started) {
                    return Ok(Next::Done(()));
                }
                self.step = StoreStep::Written;
                let row = (
                    STORAGE_CHECK_KEYSPACE,
                    self.key.clone(),
                    self.record.to_bytes()?.into(),
                );
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            StoreStep::Written => {
                result.done()?;
                if self.record.finished_at_ms.is_none() {
                    return Ok(Next::Done(()));
                }
                self.step = StoreStep::Left;
                let row = (CHECK_QUEUE_KEYSPACE, self.key.clone());
                Ok(Next::Call(IoCall::Delete(vec![row])))
            }
            StoreStep::Left => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl StoreCheckOperation {
    fn new(bucket: &str, record: StorageCheck) -> Self {
        Self {
            key: bucket.as_bytes().to_vec().into(),
            record,
            step: StoreStep::Current,
        }
    }
}

fn empty_prefix() -> Key {
    Key::from(Vec::new())
}

fn decode_check(value: Option<Value>) -> Result<Option<StorageCheck>, MigrationError> {
    Ok(value
        .map(|value| StorageCheck::from_bytes(value.as_ref()))
        .transpose()?)
}

pub(crate) fn broken_rows(
    rows: Vec<(Key, Value)>,
) -> Result<VecDeque<(VersionKey, BrokenVersion)>, MigrationError> {
    let decode = |(key, value): (Key, Value)| -> Result<_, MigrationError> {
        let key = VersionKey::from_bytes(key.as_ref())?;
        Ok((key, BrokenVersion::from_bytes(value.as_ref())?))
    };
    rows.into_iter().map(decode).collect()
}

pub(crate) fn broken_page(
    bucket: &str,
    after: Option<Key>,
    limit: usize,
) -> Result<IoCall, MigrationError> {
    Ok(IoCall::Page {
        space: BROKEN_VERSION_KEYSPACE,
        prefix: VersionKey::bucket_prefix(bucket)?.into(),
        after,
        limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use ulid::Ulid;

    fn empty_page() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    #[test]
    fn empty_queue_ends() {
        let mut checks = ProcessChecksOperation::new(None);
        assert!(matches!(
            checks.first(),
            Ok(Next::Call(IoCall::Page { .. }))
        ));
        assert_eq!(checks.next(empty_page()), Ok(Next::Done(None)));
    }

    #[test]
    fn finished_check_skipped() {
        let mut checks = ProcessChecksOperation::new(None);
        checks.first().unwrap();
        let row = (Key::from(b"bucket".to_vec()), Value::from(Vec::new()));
        let page = IoResult::Page {
            rows: vec![row],
            next: None,
        };
        assert!(matches!(checks.next(page), Ok(Next::Call(IoCall::Read(_)))));
        let mut record = StorageCheck::new(1);
        record.finished_at_ms = Some(2);
        let value = Value::from(record.to_bytes().unwrap());
        let answer = IoResult::Values(vec![Some(value)]);
        assert_eq!(checks.next(answer), Ok(Next::Done(None)));
    }

    #[test]
    fn device_role_asked() {
        // The role is read before the first page, and the page then checks as a device does.
        let realm = RealmId::from_bytes([3; 32]);
        let mut checks = ProcessChecksOperation::new(Some(realm));
        checks.first().unwrap();
        let row = (Key::from(b"bucket".to_vec()), Value::from(Vec::new()));
        let page = IoResult::Page {
            rows: vec![row],
            next: None,
        };
        assert!(matches!(checks.next(page), Ok(Next::Call(IoCall::Read(_)))));
        let record = StorageCheck::new(1);
        let value = Value::from(record.to_bytes().unwrap());
        let turn = checks.next(IoResult::Values(vec![Some(value)]));
        let role = LocalUserOperation::new(realm);
        assert_eq!(turn, Ok(Next::Call(IoCall::child(role))));
        let device = IoResult::Child(ChildOutcome::new(Ok::<bool, IoError>(true)));
        let page = CheckPageOperation::new("bucket".to_string(), record, true);
        assert_eq!(checks.next(device), Ok(Next::Call(IoCall::child(page))));
    }

    #[test]
    fn last_page_finishes() {
        let mut page = CheckPageOperation::new("bucket".to_string(), StorageCheck::new(1), false);
        page.stamp(9);
        page.first().unwrap();
        let turn = page.next(empty_page());
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(page.record.finished_at_ms, Some(9));
        let stored: Result<(), MigrationError> = Ok(());
        let answer = IoResult::Child(ChildOutcome::new(stored));
        assert_eq!(page.next(answer), Ok(Next::Done(false)));
    }

    #[test]
    fn replaced_check_kept() {
        let mut store = StoreCheckOperation::new("bucket", StorageCheck::new(1));
        store.first().unwrap();
        let newer = Value::from(StorageCheck::new(2).to_bytes().unwrap());
        let answer = IoResult::Values(vec![Some(newer)]);
        assert_eq!(store.next(answer), Ok(Next::Done(())));
    }

    #[test]
    fn finished_check_leaves() {
        let mut record = StorageCheck::new(1);
        record.finished_at_ms = Some(2);
        let stored = Value::from(record.to_bytes().unwrap());
        let mut store = StoreCheckOperation::new("bucket", record);
        store.first().unwrap();
        let turn = store.next(IoResult::Values(vec![Some(stored)]));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
        let turn = store.next(IoResult::Done);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Delete(_)))));
        assert_eq!(store.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn missing_head_stale() {
        let key = VersionKey::new("bucket", "key", Ulid::from_bytes([7; 16]));
        let mut current = IsCurrentOperation::new(&key);
        assert!(matches!(current.first(), Ok(Next::Call(IoCall::Read(_)))));
        let answer = IoResult::Values(vec![None]);
        assert_eq!(current.next(answer), Ok(Next::Done(false)));
    }
}
