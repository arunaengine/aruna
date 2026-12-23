//! Sets and reads the limits of a bucket's provider buckets and opens the next one at a limit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::{CreateImportInput, CreateImportOperation};
use super::{ImportRuleError, RULE_PAGE, provider_reason};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::BlobEffect;
use aruna_core::errors::ConversionError;
use aruna_core::events::BlobEvent;
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BUCKET_OVERFLOW_KEYSPACE, IMPORT_COUNT_KEYSPACE,
    IMPORT_DISCOVERY_KEYSPACE, IMPORTED_OBJECT_KEYSPACE, S3_BUCKET_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, read_row, values};
use aruna_core::structs::identity::group_delete::{GroupWriteError, check_group_write};
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, PLAIN_PATTERN, object_prefix,
};
use aruna_core::structs::storage::blob::{BackendRef, BucketInfo};
use aruna_core::structs::storage::group_backend::{BUCKET_DELETING, GroupStorage};
use aruna_core::structs::storage::overflow::{
    BucketLimits, BucketOverflow, LimitError, OpenFailure, count_key, overflow_key, overflow_name,
    overflow_parts,
};
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::groups::backends::backend_key;
use aruna_ops_identity::groups::fence::group_fence_key;
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::warn;
use ulid::Ulid;

/// File rows one page counts.
const FILE_PAGE: usize = 1_000;

/// Buckets with limits one page looks at.
const LIMIT_PAGE: usize = 256;

/// Why a bucket without a 1:1 link takes no limits.
const UNLINKED: &str = "The bucket is not linked 1:1 to a provider bucket. Link it to a whole \
                        provider bucket with a backend import first.";

/// Why a bucket on another storage takes no limits.
const FIXED_BUCKET: &str = "The storage of this bucket has a fixed bucket, so Aruna cannot open \
                            more. Link the bucket on an S3 storage without a fixed bucket first.";

const NO_STORAGE: &str = "The storage of the bucket is missing or disabled.";

const LINKS_CHANGED: &str = "The provider buckets of the bucket changed meanwhile. Try again.";

const UNLISTED: &str = "The next provider bucket could not be listed.";

type Turn<T> = Result<Next<T>, ImportRuleError>;

/// Sets or clears the limits of a bucket's provider buckets. The first limits count the files the
/// bucket has, and a full one opens its next provider bucket at once. A failed opening is stored
/// with the limits and never fails them.
#[derive(Debug, PartialEq)]
pub struct SetOverflowOperation {
    group_id: GroupId,
    bucket: String,
    limits: Option<BucketLimits>,
    now: SystemTime,
    step: SetStep,
    /// The rule whose provider bucket takes new files.
    open: Option<BackendImport>,
    /// The bucket had limits, so its files are counted already.
    counted: bool,
    /// The files of the open provider bucket, when this operation counted them.
    counts: Option<BucketCounters>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SetStep {
    Links,
    Storage,
    Count,
    Store,
    ReadCounts,
    Open,
}

impl Operation for SetOverflowOperation {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<()> {
        let Some(limits) = self.limits else {
            let clear = ClearLimits::new(self.group_id, &self.bucket);
            let clear = IoCall::retry(clear, self.bucket.as_bytes());
            return self.call(SetStep::Store, clear);
        };
        let refused = |error: LimitError| ImportRuleError::Invalid(error.to_string());
        limits.checked().map_err(refused)?;
        let links = ReadLinks::new(self.group_id, &self.bucket);
        self.call(SetStep::Links, IoCall::child(links))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match self.step {
            SetStep::Links => self.links_read(result.child::<BucketLinks, ImportRuleError>()??),
            SetStep::Storage => {
                open_storage(self.group_id, result.value()?)?;
                self.count()
            }
            SetStep::Count => {
                self.counts = Some(result.child::<BucketCounters, ImportRuleError>()??);
                self.store()
            }
            SetStep::Store => {
                result.child::<(), ImportRuleError>()??;
                self.stored()
            }
            SetStep::ReadCounts => self.open_full(counters(result.value()?)?),
            SetStep::Open => {
                if let Err(error) = result.child::<bool, ImportRuleError>()? {
                    let bucket = &self.bucket;
                    warn!(%bucket, %error, "The next provider bucket did not open");
                }
                Ok(Next::Done(()))
            }
        }
    }
}

impl SetOverflowOperation {
    pub fn new(
        group_id: GroupId,
        bucket: String,
        limits: Option<BucketLimits>,
        now: SystemTime,
    ) -> Self {
        Self {
            group_id,
            bucket,
            limits,
            now,
            step: SetStep::Links,
            open: None,
            counted: false,
            counts: None,
        }
    }

    fn call(&mut self, step: SetStep, call: IoCall) -> Turn<()> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn open(&self) -> Result<&BackendImport, ImportRuleError> {
        let open = self.open.as_ref();
        open.ok_or(ImportRuleError::Unexpected("SetOverflow"))
    }

    fn links_read(&mut self, links: BucketLinks) -> Turn<()> {
        let open = links.open().cloned();
        let open = open.ok_or_else(|| ImportRuleError::Invalid(UNLINKED.to_string()))?;
        self.counted = links.row.is_some_and(|row| row.limits.is_some());
        let read = read_row(STORAGE_BACKEND_KEYSPACE, backend_key(open.backend_id));
        self.open = Some(open);
        self.call(SetStep::Storage, read)
    }

    fn count(&mut self) -> Turn<()> {
        if self.counted {
            return self.store();
        }
        let count = CountFiles::new(self.open()?.import_id);
        self.call(SetStep::Count, IoCall::child(count))
    }

    fn store(&mut self) -> Turn<()> {
        let limits = self.limits;
        let store = StoreLimits {
            link: self.open()?.clone(),
            limits: limits.ok_or(ImportRuleError::Unexpected("SetOverflow"))?,
            counts: self.counts,
            written: false,
        };
        let store = IoCall::retry(store, self.bucket.as_bytes());
        self.call(SetStep::Store, store)
    }

    fn stored(&mut self) -> Turn<()> {
        match (self.limits, self.counts) {
            (None, _) => Ok(Next::Done(())),
            (_, Some(counts)) => self.open_full(counts),
            (_, None) => {
                let key = count_key(self.open()?.import_id);
                self.call(SetStep::ReadCounts, read_row(IMPORT_COUNT_KEYSPACE, key))
            }
        }
    }

    /// Opens the next provider bucket when the open one is full.
    fn open_full(&mut self, counts: BucketCounters) -> Turn<()> {
        if !self.limits.is_some_and(|limits| limits.reached(&counts)) {
            return Ok(Next::Done(()));
        }
        let mut next = OpenNextOperation::new(self.group_id, self.bucket.clone(), self.now);
        // Files counted just now need no second count.
        next.counts = self.counts;
        self.call(SetStep::Open, IoCall::child(next))
    }
}

/// The limits of a bucket and the provider buckets linked 1:1 to it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OverflowStatus {
    pub limits: Option<BucketLimits>,
    /// The last try to open a provider bucket, if it failed.
    pub failure: Option<OpenFailure>,
    /// Oldest first; empty for a bucket without a 1:1 link.
    pub buckets: Vec<ProviderBucket>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderBucket {
    pub import_id: Ulid,
    pub backend_id: Ulid,
    pub bucket: String,
    pub objects: u64,
    pub bytes: u64,
    /// New files go here.
    pub open: bool,
}

impl ProviderBucket {
    fn count(&mut self, counts: &BucketCounters) {
        (self.objects, self.bytes) = (counts.objects, counts.logical_bytes);
    }
}

/// Reads the limits and the provider buckets of a bucket. Files that nothing counts, as the
/// bucket has no limits, are counted now.
#[derive(Debug, PartialEq)]
pub struct ReadOverflowOperation {
    group_id: GroupId,
    bucket: String,
    step: ReadStep,
    status: OverflowStatus,
    /// Places in the status of the provider buckets still to count.
    left: VecDeque<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReadStep {
    Links,
    Counts,
    Count,
}

impl Operation for ReadOverflowOperation {
    type Output = OverflowStatus;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<OverflowStatus> {
        let links = ReadLinks::new(self.group_id, &self.bucket);
        self.call(ReadStep::Links, IoCall::child(links))
    }

    fn next(&mut self, result: IoResult) -> Turn<OverflowStatus> {
        match self.step {
            ReadStep::Links => self.links_read(result.child::<BucketLinks, ImportRuleError>()??),
            ReadStep::Counts => self.counts_read(result.values()?),
            ReadStep::Count => {
                let counts = result.child::<BucketCounters, ImportRuleError>()??;
                let at = self.left.pop_front();
                if let Some(found) = at.and_then(|at| self.status.buckets.get_mut(at)) {
                    found.count(&counts);
                }
                self.count_next()
            }
        }
    }
}

impl ReadOverflowOperation {
    pub fn new(group_id: GroupId, bucket: String) -> Self {
        Self {
            group_id,
            bucket,
            step: ReadStep::Links,
            status: OverflowStatus::default(),
            left: VecDeque::new(),
        }
    }

    fn call(&mut self, step: ReadStep, call: IoCall) -> Turn<OverflowStatus> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn links_read(&mut self, links: BucketLinks) -> Turn<OverflowStatus> {
        let open = links.open().map(|rule| rule.import_id);
        let buckets = links.whole().filter_map(|rule| {
            Some(ProviderBucket {
                import_id: rule.import_id,
                backend_id: rule.backend_id,
                bucket: rule.mapped_bucket()?.to_string(),
                objects: 0,
                bytes: 0,
                open: Some(rule.import_id) == open,
            })
        });
        self.status.buckets = buckets.collect();
        if let Some(row) = links.row {
            (self.status.limits, self.status.failure) = (row.limits, row.failure);
        }
        let ids = self.status.buckets.iter().map(|found| found.import_id);
        let reads = ids.map(|id| (IMPORT_COUNT_KEYSPACE, count_key(id)));
        let read = IoCall::Read(reads.collect());
        self.call(ReadStep::Counts, read)
    }

    fn counts_read(&mut self, values: Vec<Option<Value>>) -> Turn<OverflowStatus> {
        let limited = self.status.limits.is_some();
        let buckets = self.status.buckets.iter_mut().zip(values);
        for (at, (found, value)) in buckets.enumerate() {
            // Without limits the counts of the open bucket end where the limits did.
            match value.filter(|_| limited || !found.open) {
                Some(value) => found.count(&BucketCounters::from_bytes(&value)?),
                None => self.left.push_back(at),
            }
        }
        self.count_next()
    }

    fn count_next(&mut self) -> Turn<OverflowStatus> {
        let next = self.left.front();
        let Some(found) = next.and_then(|at| self.status.buckets.get(*at)) else {
            return Ok(Next::Done(std::mem::take(&mut self.status)));
        };
        let count = CountFiles::new(found.import_id);
        self.call(ReadStep::Count, IoCall::child(count))
    }
}

