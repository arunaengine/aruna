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

/// Opens the next provider bucket of a bucket whose open one is full, after counting its files
/// again. Outputs whether one was opened; a failed try is stored with the limits instead.
#[derive(Debug, PartialEq)]
pub struct OpenNextOperation {
    group_id: GroupId,
    bucket: String,
    now: SystemTime,
    step: OpenStep,
    links: BucketLinks,
    storage: Option<GroupStorage>,
    /// The files of the open provider bucket.
    counts: Option<BucketCounters>,
    /// The provider bucket tried last.
    number: usize,
    name: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OpenStep {
    Links,
    Storage,
    Count,
    Settle,
    Ensure,
    List,
    Link,
}

impl Operation for OpenNextOperation {
    type Output = bool;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<bool> {
        let links = ReadLinks::new(self.group_id, &self.bucket);
        self.call(OpenStep::Links, IoCall::child(links))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            OpenStep::Links => self.links_read(result.child::<BucketLinks, ImportRuleError>()??),
            OpenStep::Storage => self.storage_read(values::<2>(result)?),
            OpenStep::Count => self.counted(result.child::<BucketCounters, ImportRuleError>()??),
            OpenStep::Settle => {
                result.child::<(), ImportRuleError>()??;
                Ok(Next::Done(false))
            }
            OpenStep::Ensure => self.ensured(result.blob()?),
            OpenStep::List => self.listed(result.blob()?),
            OpenStep::Link => self.linked(result.child::<bool, ImportRuleError>()?),
        }
    }
}

impl OpenNextOperation {
    pub fn new(group_id: GroupId, bucket: String, now: SystemTime) -> Self {
        Self {
            group_id,
            bucket,
            now,
            step: OpenStep::Links,
            links: BucketLinks::default(),
            storage: None,
            counts: None,
            number: 0,
            name: String::new(),
        }
    }

    fn call(&mut self, step: OpenStep, call: IoCall) -> Turn<bool> {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// A bucket deleted or without limits by now opens nothing.
    fn links_read(&mut self, links: BucketLinks) -> Turn<bool> {
        let limited = links.row.as_ref().is_some_and(|row| row.limits.is_some());
        let Some(open) = links.open().filter(|_| limited) else {
            return Ok(Next::Done(false));
        };
        let reads = vec![
            (STORAGE_BACKEND_KEYSPACE, backend_key(open.backend_id)),
            group_fence_key(self.group_id),
        ];
        self.links = links;
        self.call(OpenStep::Storage, IoCall::Read(reads))
    }

    fn storage_read(&mut self, [storage, fence]: [Option<Value>; 2]) -> Turn<bool> {
        match check_group_write(fence.as_deref()) {
            Err(error) if group_ended(&error) => return Ok(Next::Done(false)),
            checked => checked?,
        }
        match open_storage(self.group_id, storage) {
            Ok(storage) => self.storage = Some(storage),
            Err(ImportRuleError::Invalid(reason)) => return self.fail(reason),
            Err(error) => return Err(error),
        }
        match (self.counts, self.links.open()) {
            (Some(counts), _) => self.counted(counts),
            (None, Some(open)) => {
                let count = CountFiles::new(open.import_id);
                self.call(OpenStep::Count, IoCall::child(count))
            }
            (None, None) => Err(ImportRuleError::Unexpected("OpenNext")),
        }
    }

    /// Counts only grow with writes, so deleted files may leave room.
    fn counted(&mut self, counts: BucketCounters) -> Turn<bool> {
        self.counts = Some(counts);
        let limits = self.links.row.as_ref().and_then(|row| row.limits);
        if limits.is_none_or(|limits| limits.has_room(&counts)) {
            return self.settle(Ok(counts));
        }
        self.number = self.links.whole().count();
        self.ensure_next()
    }

    fn storage(&self) -> Result<&GroupStorage, ImportRuleError> {
        let storage = self.storage.as_ref();
        storage.ok_or(ImportRuleError::Unexpected("OpenNext"))
    }

    /// Finds or creates the provider bucket with the next free number. A name that a rule uses,
    /// that holds Aruna's own files or that is still being removed is skipped.
    fn ensure_next(&mut self) -> Turn<bool> {
        let storage = self.storage()?;
        let backend_id = storage.backend_id;
        let taken = |name: &str| {
            let mut rules = self.links.rules.iter();
            rules.any(|rule| rule.uses_bucket(backend_id, name))
                || storage.layout_buckets().contains(&name)
                || storage.bucket_state(name) == Some(BUCKET_DELETING)
        };
        let first = self.links.whole().next();
        let base = first.and_then(BackendImport::mapped_bucket);
        let base = base.ok_or(ImportRuleError::Unexpected("OpenNext"))?;
        let mut names = (self.number + 1..).map(|number| (number, overflow_name(base, number)));
        let free = names.find(|(_, name)| !taken(name));
        let (number, name) = free.ok_or(ImportRuleError::Unexpected("OpenNext"))?;
        let ensure = BlobEffect::EnsureBucket {
            backend: BackendRef::Group(backend_id),
            bucket: name.clone(),
        };
        (self.number, self.name) = (number, name);
        self.call(OpenStep::Ensure, IoCall::blob(ensure))
    }

    fn ensured(&mut self, event: BlobEvent) -> Turn<bool> {
        match event {
            BlobEvent::BucketReady { created: true } => self.link(true),
            // An empty one was left by a crash; files in it belong to somebody else.
            BlobEvent::BucketReady { created: false } => {
                let list = BlobEffect::ListExternal {
                    backend: BackendRef::Group(self.storage()?.backend_id),
                    prefix: format!("{}/", self.name),
                    start_after: None,
                    limit: 1,
                };
                self.call(OpenStep::List, IoCall::blob(list))
            }
            BlobEvent::Error(error) => self.fail(error.reason()),
            _ => Err(ImportRuleError::Unexpected("Ensure")),
        }
    }

    fn listed(&mut self, event: BlobEvent) -> Turn<bool> {
        match event {
            BlobEvent::ExternalListed { objects, .. } if objects.is_empty() => self.link(false),
            BlobEvent::ExternalListed { .. } => self.ensure_next(),
            // The text of a listing error can carry signed URLs, so it is never stored.
            BlobEvent::Error(error) => {
                let reason = provider_reason(&error.to_string()).unwrap_or(UNLISTED);
                self.fail(reason.to_string())
            }
            _ => Err(ImportRuleError::Unexpected("List")),
        }
    }

    fn link(&mut self, created: bool) -> Turn<bool> {
        let (Some(open), Some(counts)) = (self.links.open().cloned(), self.counts) else {
            return Err(ImportRuleError::Unexpected("OpenNext"));
        };
        let next = NextLink {
            open,
            counts,
            name: self.name.clone(),
            created,
            now: self.now,
        };
        let build = move || LinkNext::new(next.clone());
        let link = IoCall::retry_with(build, self.bucket.as_bytes());
        self.call(OpenStep::Link, link)
    }

    fn linked(&mut self, linked: Result<bool, ImportRuleError>) -> Turn<bool> {
        match linked {
            Ok(opened) => Ok(Next::Done(opened)),
            Err(ImportRuleError::GroupWrite(error)) if group_ended(&error) => Ok(Next::Done(false)),
            Err(ImportRuleError::Invalid(reason) | ImportRuleError::Conflict(reason)) => {
                self.fail(reason)
            }
            Err(error) => Err(error),
        }
    }

    fn fail(&mut self, reason: String) -> Turn<bool> {
        let at = self.now.duration_since(UNIX_EPOCH).unwrap_or_default();
        let failure = OpenFailure {
            reason,
            at_ms: at.as_millis() as u64,
        };
        self.settle(Err(failure))
    }

    /// Ends without a new provider bucket: with the new count, or with the failure.
    fn settle(&mut self, outcome: Result<BucketCounters, OpenFailure>) -> Turn<bool> {
        let open = self.links.row.as_ref().map(|row| row.open);
        let settle = SettleOpening {
            group_id: self.group_id,
            bucket: self.bucket.clone(),
            open: open.ok_or(ImportRuleError::Unexpected("OpenNext"))?,
            outcome,
            written: false,
        };
        let settle = IoCall::retry(settle, self.bucket.as_bytes());
        self.call(OpenStep::Settle, settle)
    }
}

/// Opens the next provider bucket of every bucket on this node whose open one is full. Outputs
/// whether any bucket has limits. A bucket that fails never stops the others.
#[derive(Debug, PartialEq)]
pub struct OpenFullOperation {
    now_ms: u64,
    pages: PrefixPages,
    step: FullStep,
    /// The buckets with limits of the current page.
    limited: Vec<(GroupId, String, BucketOverflow)>,
    full: VecDeque<(GroupId, String)>,
    found: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FullStep {
    Page,
    Counts,
    Open,
}

type FullTurn = Result<Next<bool>, IoError>;

impl Operation for OpenFullOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> FullTurn {
        self.next_page()
    }

    fn next(&mut self, result: IoResult) -> FullTurn {
        match self.step {
            FullStep::Page => {
                let rows = self.pages.take(result)?;
                self.page_read(rows)
            }
            FullStep::Counts => self.counts_read(result.values()?),
            FullStep::Open => {
                if let Err(error) = result.child::<bool, ImportRuleError>()? {
                    warn!(%error, "The next provider bucket of a full bucket did not open");
                }
                self.open_next()
            }
        }
    }
}

impl OpenFullOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            pages: PrefixPages::new(BUCKET_OVERFLOW_KEYSPACE, Key::from(Vec::new()), LIMIT_PAGE),
            step: FullStep::Page,
            limited: Vec::new(),
            full: VecDeque::new(),
            found: false,
        }
    }

    fn call(&mut self, step: FullStep, call: IoCall) -> FullTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn next_page(&mut self) -> FullTurn {
        let page = self.pages.call();
        self.call(FullStep::Page, page)
    }

    fn page_read(&mut self, rows: Vec<(Key, Value)>) -> FullTurn {
        for (key, value) in rows {
            match (overflow_parts(&key), BucketOverflow::from_bytes(&value)) {
                (Some((group_id, bucket)), Ok(row)) if row.limits.is_some() => {
                    self.limited.push((group_id, bucket.to_string(), row));
                }
                (Some(_), Ok(_)) => {}
                _ => warn!("The provider bucket limits of a bucket could not be read"),
            }
        }
        self.found |= !self.limited.is_empty();
        let opens = self.limited.iter().map(|(_, _, row)| row.open);
        let reads = opens.map(|open| (IMPORT_COUNT_KEYSPACE, count_key(open)));
        let read = IoCall::Read(reads.collect());
        self.call(FullStep::Counts, read)
    }

    fn counts_read(&mut self, values: Vec<Option<Value>>) -> FullTurn {
        let limited = std::mem::take(&mut self.limited);
        for ((group_id, bucket, row), value) in limited.into_iter().zip(values) {
            match counters(value) {
                Ok(counts) if row.wakes(&counts, self.now_ms) => {
                    self.full.push_back((group_id, bucket));
                }
                Ok(_) => {}
                Err(error) => warn!(%bucket, %error, "The files of a bucket have no valid count"),
            }
        }
        self.open_next()
    }

    fn open_next(&mut self) -> FullTurn {
        if let Some((group_id, bucket)) = self.full.pop_front() {
            let now = UNIX_EPOCH + Duration::from_millis(self.now_ms);
            let next = OpenNextOperation::new(group_id, bucket, now);
            return self.call(FullStep::Open, IoCall::child(next));
        }
        match self.pages.done() {
            true => Ok(Next::Done(self.found)),
            false => self.next_page(),
        }
    }
}

/// The overflow row of a bucket and the import rules of its group.
#[derive(Clone, Debug, Default, PartialEq)]
struct BucketLinks {
    bucket: String,
    row: Option<BucketOverflow>,
    rules: Vec<BackendImport>,
}

impl BucketLinks {
    /// The rules that link the bucket whole to a provider bucket, oldest first.
    fn whole(&self) -> impl Iterator<Item = &BackendImport> {
        let rules = self.rules.iter();
        rules.filter(move |rule| links_whole(rule, &self.bucket))
    }

    /// The rule whose provider bucket takes new files: the one the row names, else the link.
    fn open(&self) -> Option<&BackendImport> {
        let open = self.row.as_ref().map(|row| row.open);
        self.whole()
            .find(|rule| open.is_none_or(|open| rule.import_id == open))
    }
}

/// Reads the overflow row first, so the rule it names is among the rules read after it.
#[derive(Debug, PartialEq)]
struct ReadLinks {
    group_id: GroupId,
    links: BucketLinks,
    pages: Option<PrefixPages>,
}

impl Operation for ReadLinks {
    type Output = BucketLinks;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<BucketLinks> {
        let key = overflow_key(self.group_id, &self.links.bucket);
        Ok(Next::Call(read_row(BUCKET_OVERFLOW_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<BucketLinks> {
        let Some(pages) = self.pages.as_mut() else {
            self.links.row = overflow_row(result.value()?)?;
            let pages = rule_pages(self.group_id);
            let page = pages.call();
            self.pages = Some(pages);
            return Ok(Next::Call(page));
        };
        for (_, value) in pages.take(result)? {
            self.links.rules.push(BackendImport::from_bytes(&value)?);
        }
        match pages.done() {
            true => Ok(Next::Done(std::mem::take(&mut self.links))),
            false => Ok(Next::Call(pages.call())),
        }
    }
}

impl ReadLinks {
    fn new(group_id: GroupId, bucket: &str) -> Self {
        Self {
            group_id,
            links: BucketLinks {
                bucket: bucket.to_string(),
                ..BucketLinks::default()
            },
            pages: None,
        }
    }
}

/// Counts the files an import rule records, page by page.
#[derive(Debug, PartialEq)]
struct CountFiles {
    pages: PrefixPages,
    counts: BucketCounters,
}

impl Operation for CountFiles {
    type Output = BucketCounters;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<BucketCounters> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<BucketCounters> {
        for (_, value) in self.pages.take(result)? {
            let size = ImportedObject::from_bytes(&value)?.size;
            self.counts.objects += 1;
            self.counts.logical_bytes = self.counts.logical_bytes.saturating_add(size);
        }
        match self.pages.done() {
            true => Ok(Next::Done(self.counts)),
            false => Ok(Next::Call(self.pages.call())),
        }
    }
}

impl CountFiles {
    fn new(import_id: Ulid) -> Self {
        let prefix = object_prefix(import_id);
        Self {
            pages: PrefixPages::new(IMPORTED_OBJECT_KEYSPACE, prefix, FILE_PAGE),
            counts: BucketCounters::default(),
        }
    }
}

