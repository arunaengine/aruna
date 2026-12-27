//! Sets and reads the limits of a bucket's provider buckets and opens the next one at a limit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::{CreateImportInput, CreateImportOperation};
use super::{ImportRuleError, RULE_PAGE};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::BlobEffect;
use aruna_core::errors::{BlobError, ConversionError};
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
    BucketLimits, BucketOverflow, LimitError, OPEN_RETRY_MS, OpenFailure, count_key, overflow_key,
    overflow_name, overflow_parts,
};
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::groups::backends::backend_key;
use aruna_ops_identity::groups::backends::place::connect_bucket;
use aruna_ops_identity::groups::fence::group_fence_key;
use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::warn;
use ulid::Ulid;

/// File rows one page counts.
const FILE_PAGE: usize = 1_000;

/// Buckets with limits one page looks at.
const LIMIT_PAGE: usize = 256;

/// Names the provider may refuse in one try, so a key without any access ends.
const NAME_TRIES: usize = 20;

/// Why a bucket without a 1:1 link takes no limits.
const UNLINKED: &str = "The bucket is not linked 1:1 to a provider bucket. Link it to a whole \
                        provider bucket with a backend import first.";

/// Why a bucket on another storage takes no limits.
const FIXED_BUCKET: &str = "The storage of this bucket has a fixed bucket, so Aruna cannot open \
                            more. Link the bucket on an S3 storage without a fixed bucket first.";

const NO_STORAGE: &str = "The storage of the bucket is missing or disabled.";

const LINKS_CHANGED: &str = "The provider buckets of the bucket changed meanwhile. Try again.";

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
        let next = OpenNextOperation::new(self.group_id, self.bucket.clone(), self.now);
        self.call(SetStep::Open, IoCall::child(next))
    }
}

/// The limits of a bucket and the provider buckets linked 1:1 to it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OverflowStatus {
    pub limits: Option<BucketLimits>,
    /// The last try to open a provider bucket, if it failed.
    pub failure: Option<OpenFailure>,
    /// Why the bucket takes no limits, if it does not.
    pub blocked: Option<String>,
    /// Oldest first; empty for a bucket without a 1:1 link.
    pub buckets: Vec<ProviderBucket>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderBucket {
    pub import_id: Ulid,
    pub backend_id: Ulid,
    pub bucket: String,
    /// `None` when nothing counts the files and the reader did not ask to.
    pub objects: Option<u64>,
    pub bytes: Option<u64>,
    /// New files go here.
    pub open: bool,
}

impl ProviderBucket {
    fn count(&mut self, counts: &BucketCounters) {
        self.objects = Some(counts.objects);
        self.bytes = Some(counts.logical_bytes);
    }
}

/// Reads the limits and the provider buckets of a bucket, with the counts its limits keep.
#[derive(Debug, PartialEq)]
pub struct ReadOverflowOperation {
    group_id: GroupId,
    bucket: String,
    step: ReadStep,
    status: OverflowStatus,
    /// Counts the files of a bucket without limits, which reads the record of each one.
    counting: bool,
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
            counting: false,
            left: VecDeque::new(),
        }
    }

    /// Whether files that nothing counts, as the bucket has no limits, are counted now.
    pub fn counting(mut self, counting: bool) -> Self {
        self.counting = counting;
        self
    }

    fn call(&mut self, step: ReadStep, call: IoCall) -> Turn<OverflowStatus> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn links_read(&mut self, links: BucketLinks) -> Turn<OverflowStatus> {
        let Some(link) = links.open() else {
            self.status.blocked = Some(UNLINKED.to_string());
            return Ok(Next::Done(std::mem::take(&mut self.status)));
        };
        let (open, storage) = (link.import_id, backend_key(link.backend_id));
        let buckets = links.whole().filter_map(|rule| {
            Some(ProviderBucket {
                import_id: rule.import_id,
                backend_id: rule.backend_id,
                bucket: rule.mapped_bucket()?.to_string(),
                objects: None,
                bytes: None,
                open: rule.import_id == open,
            })
        });
        self.status.buckets = buckets.collect();
        if let Some(row) = links.row {
            (self.status.limits, self.status.failure) = (row.limits, row.failure);
        }
        let ids = self.status.buckets.iter().map(|found| found.import_id);
        let counts = ids.map(|id| (IMPORT_COUNT_KEYSPACE, count_key(id)));
        let reads = std::iter::once((STORAGE_BACKEND_KEYSPACE, storage)).chain(counts);
        let read = IoCall::Read(reads.collect());
        self.call(ReadStep::Counts, read)
    }

    fn counts_read(&mut self, values: Vec<Option<Value>>) -> Turn<OverflowStatus> {
        let mut values = values.into_iter();
        match open_storage(self.group_id, values.next().flatten()) {
            Ok(_) => {}
            Err(ImportRuleError::Invalid(reason)) => self.status.blocked = Some(reason),
            Err(error) => return Err(error),
        }
        let limited = self.status.limits.is_some();
        let buckets = self.status.buckets.iter_mut().zip(values);
        for (at, (found, value)) in buckets.enumerate() {
            // Without limits nothing keeps the stored counts.
            match limited {
                true => found.count(&counters(value)?),
                false if self.counting => self.left.push_back(at),
                false => {}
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

/// Sends the new files of a bucket whose open provider bucket is full to an older one with room
/// again, else to a new one. Outputs whether a new one opened; a failed try is stored instead.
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
    /// Older provider buckets with room again, oldest first, by rule and name.
    roomy: VecDeque<(Ulid, String)>,
    /// The provider bucket tried last.
    number: usize,
    name: String,
    /// Why the provider refused the names tried before.
    refusals: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OpenStep {
    Links,
    Storage,
    /// Tests the provider bucket of this rule.
    Test(Ulid),
    Settle,
    Ensure,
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
            OpenStep::Storage => self.storage_read(result.values()?),
            OpenStep::Test(import_id) => match result.blob()? {
                BlobEvent::BucketExists {
                    writable: Some(true),
                    ..
                } => self.settle(import_id, None),
                _ => self.next_roomy(),
            },
            OpenStep::Settle => {
                result.child::<(), ImportRuleError>()??;
                Ok(Next::Done(false))
            }
            OpenStep::Ensure => self.ensured(result.blob()?),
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
            roomy: VecDeque::new(),
            number: 0,
            name: String::new(),
            refusals: Vec::new(),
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
        let mut reads = vec![
            (STORAGE_BACKEND_KEYSPACE, backend_key(open.backend_id)),
            group_fence_key(self.group_id),
        ];
        let counts = links.whole().map(|rule| count_key(rule.import_id));
        reads.extend(counts.map(|key| (IMPORT_COUNT_KEYSPACE, key)));
        self.links = links;
        self.call(OpenStep::Storage, IoCall::Read(reads))
    }

    fn storage_read(&mut self, values: Vec<Option<Value>>) -> Turn<bool> {
        let mut values = values.into_iter();
        let (storage, fence) = (values.next().flatten(), values.next().flatten());
        match check_group_write(fence.as_deref()) {
            Err(error) if group_ended(&error) => return Ok(Next::Done(false)),
            checked => checked?,
        }
        match open_storage(self.group_id, storage) {
            Ok(storage) => self.storage = Some(storage),
            Err(ImportRuleError::Invalid(reason)) => return self.fail(reason),
            Err(error) => return Err(error),
        }
        let counts = values.map(counters).collect::<Result<Vec<_>, _>>()?;
        self.place(&counts)
    }

    /// The open provider bucket stays until it is full. Then the oldest one that deletes left
    /// enough room in is next, before a new one.
    fn place(&mut self, counts: &[BucketCounters]) -> Turn<bool> {
        let row = self.links.row.as_ref();
        let limited = row.and_then(|row| Some((row.open, row.limits?)));
        let (open, limits) = limited.ok_or(ImportRuleError::Unexpected("OpenNext"))?;
        let links: Vec<_> = self.links.whole().zip(counts).collect();
        let opened = links.iter().find(|(rule, _)| rule.import_id == open);
        let opened = *opened.ok_or(ImportRuleError::Unexpected("OpenNext"))?.1;
        if !limits.reached(&opened) {
            return self.settle(open, None);
        }
        let roomy = links.iter().filter(|(_, counts)| limits.has_room(counts));
        let roomy = roomy.filter_map(|(rule, _)| Some((rule.import_id, rule.mapped_bucket()?)));
        self.roomy = roomy.map(|(id, name)| (id, name.to_string())).collect();
        self.counts = Some(opened);
        self.number = links.len();
        self.next_roomy()
    }

    /// The key may have lost the right to write to an older provider bucket, so it is tested
    /// like a new one before all new files go there.
    fn next_roomy(&mut self) -> Turn<bool> {
        let Some((import_id, bucket)) = self.roomy.pop_front() else {
            return self.ensure_next();
        };
        let backend = BackendRef::Group(self.storage()?.backend_id);
        let head = BlobEffect::HeadBucket { backend, bucket };
        self.call(OpenStep::Test(import_id), IoCall::blob(head))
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
            unused: true,
        };
        (self.number, self.name) = (number, name);
        self.call(OpenStep::Ensure, connect_bucket(ensure))
    }

    fn ensured(&mut self, event: BlobEvent) -> Turn<bool> {
        match event {
            BlobEvent::BucketReady {
                created,
                used: false,
            } => self.link(created),
            // Files in it belong to somebody else; an empty one may be left by a crash.
            BlobEvent::BucketReady { .. } => self.ensure_next(),
            BlobEvent::Error(BlobError::MakeBucketError(reason)) => self.name_refused(reason),
            BlobEvent::Error(error) => self.fail(error.reason()),
            _ => Err(ImportRuleError::Unexpected("Ensure")),
        }
    }

    /// Another account may own the name, so the next number is tried.
    fn name_refused(&mut self, reason: String) -> Turn<bool> {
        self.refusals.push(reason);
        if self.refusals.len() < NAME_TRIES {
            return self.ensure_next();
        }
        let first = self.refusals.swap_remove(0);
        self.fail(first)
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
        self.settle(self.opened()?, Some(failure))
    }

    /// The rule whose provider bucket took new files so far.
    fn opened(&self) -> Result<Ulid, ImportRuleError> {
        let open = self.links.row.as_ref().map(|row| row.open);
        open.ok_or(ImportRuleError::Unexpected("OpenNext"))
    }

    /// Ends without a new provider bucket: `next` has room, or the opening failed.
    fn settle(&mut self, next: Ulid, failure: Option<OpenFailure>) -> Turn<bool> {
        let settle = SettleOpening {
            group_id: self.group_id,
            bucket: self.bucket.clone(),
            open: self.opened()?,
            next,
            failure,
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

/// Reads the stored count of a link and counts its files in one snapshot, so a file that is
/// written or deleted meanwhile is in both or in neither.
#[derive(Debug, PartialEq)]
struct ComparedCount {
    import_id: Ulid,
    before: Option<BucketCounters>,
    files: CountFiles,
}

impl Operation for ComparedCount {
    type Output = (BucketCounters, BucketCounters);
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<Self::Output> {
        let key = count_key(self.import_id);
        Ok(Next::Call(read_row(IMPORT_COUNT_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        let Some(before) = self.before else {
            self.before = Some(counters(result.value()?)?);
            return Ok(Next::Call(self.files.pages.call()));
        };
        Ok(match self.files.next(result)? {
            Next::Done(counts) => Next::Done((before, counts)),
            _ => Next::Call(self.files.pages.call()),
        })
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }
}

/// Counts the files of a link whose bucket has limits and corrects the stored count by the
/// difference, so files added meanwhile stay in it. Outputs `None` without limits.
#[derive(Debug, PartialEq)]
pub struct RecountOperation {
    rule: BackendImport,
    step: RecountStep,
    /// The stored count before the files were counted.
    before: BucketCounters,
    counts: BucketCounters,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecountStep {
    Read,
    Count,
    Correct,
}

impl Operation for RecountOperation {
    type Output = Option<BucketCounters>;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<Option<BucketCounters>> {
        let limits = overflow_key(self.rule.group_id, &self.rule.bucket);
        Ok(Next::Call(read_row(BUCKET_OVERFLOW_KEYSPACE, limits)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<BucketCounters>> {
        match self.step {
            RecountStep::Read => {
                if overflow_row(result.value()?)?.is_none_or(|row| row.limits.is_none()) {
                    return Ok(Next::Done(None));
                }
                self.step = RecountStep::Count;
                let count = ComparedCount {
                    import_id: self.rule.import_id,
                    before: None,
                    files: CountFiles::new(self.rule.import_id),
                };
                Ok(Next::Call(IoCall::child(count)))
            }
            RecountStep::Count => {
                (self.before, self.counts) =
                    result.child::<(BucketCounters, BucketCounters), ImportRuleError>()??;
                self.step = RecountStep::Correct;
                let correct = CorrectCount {
                    import_id: self.rule.import_id,
                    before: self.before,
                    counts: self.counts,
                    written: false,
                };
                let seed = self.rule.import_id.to_bytes();
                Ok(Next::Call(IoCall::retry(correct, &seed)))
            }
            RecountStep::Correct => {
                result.child::<(), ImportRuleError>()??;
                Ok(Next::Done(Some(self.counts)))
            }
        }
    }
}

impl RecountOperation {
    pub fn new(rule: &BackendImport) -> Self {
        Self {
            rule: rule.clone(),
            step: RecountStep::Read,
            before: BucketCounters::default(),
            counts: BucketCounters::default(),
        }
    }
}

/// Moves the stored count from `before` to `counts` in one transaction, on top of what uploads
/// added since. `versions` numbers the recounts: after one that ended meanwhile the difference is
/// off already, and the larger count stays, as either may have missed files.
#[derive(Clone, Debug, PartialEq)]
struct CorrectCount {
    import_id: Ulid,
    before: BucketCounters,
    counts: BucketCounters,
    written: bool,
}

impl Operation for CorrectCount {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<()> {
        let key = count_key(self.import_id);
        Ok(Next::Call(read_row(IMPORT_COUNT_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        if self.written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        self.written = true;
        let now = counters(result.value()?)?;
        let first = now.versions == self.before.versions;
        let moved = |now: u64, before: u64, counted: u64| match first {
            true => now.saturating_add(counted).saturating_sub(before),
            false => now.max(counted),
        };
        let counts = BucketCounters {
            objects: moved(now.objects, self.before.objects, self.counts.objects),
            logical_bytes: moved(
                now.logical_bytes,
                self.before.logical_bytes,
                self.counts.logical_bytes,
            ),
            versions: now.versions.wrapping_add(1),
            ..now
        };
        let key = count_key(self.import_id);
        let write = (IMPORT_COUNT_KEYSPACE, key, counts.to_bytes()?.into());
        Ok(Next::Call(IoCall::Write(vec![write])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Stores new limits in one transaction that reads the link, the bucket and the storage again.
#[derive(Clone, Debug, PartialEq)]
struct StoreLimits {
    link: BackendImport,
    limits: BucketLimits,
    /// The files of the link's provider bucket, unless they were counted before.
    counts: Option<BucketCounters>,
    written: bool,
}

impl Operation for StoreLimits {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<()> {
        let (group_id, bucket) = (self.link.group_id, self.link.bucket.as_str());
        Ok(Next::Call(IoCall::Read(vec![
            (BUCKET_OVERFLOW_KEYSPACE, overflow_key(group_id, bucket)),
            (BACKEND_IMPORT_KEYSPACE, self.link.key()),
            (S3_BUCKET_KEYSPACE, bucket.as_bytes().to_vec().into()),
            (STORAGE_BACKEND_KEYSPACE, backend_key(self.link.backend_id)),
            group_fence_key(group_id),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        if self.written {
            result.done()?;
            // The schedule looks at the limits from now on, also when the opening is cut off.
            let wake = TaskEffect::ShortenTimer {
                key: TaskKey::RunBackendImports,
                after: Duration::from_millis(OPEN_RETRY_MS),
            };
            return Ok(Next::Then {
                output: (),
                calls: vec![IoCall::task(wake)],
            });
        }
        self.written = true;
        self.write(values::<5>(result)?)
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl StoreLimits {
    fn write(&self, [row, rule, bucket, storage, fence]: [Option<Value>; 5]) -> Turn<()> {
        check_group_write(fence.as_deref())?;
        let (group_id, open) = (self.link.group_id, self.link.import_id);
        let rule = rule.as_deref().map(BackendImport::from_bytes).transpose()?;
        let linked = rule.is_some_and(|rule| links_whole(&rule, &self.link.bucket));
        let bucket = bucket.as_deref().map(BucketInfo::from_bytes).transpose()?;
        let owned = bucket.is_some_and(|info| info.group_id == group_id);
        let row = overflow_row(row)?;
        let current = row.as_ref().is_none_or(|row| row.open == open);
        // Limits cleared meanwhile ended the counting, so the stored count may lack files.
        let counted = self.counts.is_some() || row.is_some_and(|row| row.limits.is_some());
        if !(linked && owned && current && counted) {
            return Err(ImportRuleError::Conflict(LINKS_CHANGED.to_string()));
        }
        open_storage(group_id, storage)?;
        let row = BucketOverflow {
            limits: Some(self.limits),
            open,
            failure: None,
        };
        let mut writes = vec![overflow_write(group_id, &self.link.bucket, &row)?];
        if let Some(counts) = self.counts {
            writes.push((
                IMPORT_COUNT_KEYSPACE,
                count_key(open),
                counts.to_bytes()?.into(),
            ));
        }
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

/// Clears the limits in one transaction. The row of a bucket with several provider buckets
/// stays, as it names the one that takes new files.
#[derive(Clone, Debug, PartialEq)]
struct ClearLimits {
    group_id: GroupId,
    bucket: String,
    step: ClearStep,
    row: Option<BucketOverflow>,
    pages: PrefixPages,
    links: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClearStep {
    Row,
    Rules,
    Write,
}

impl Operation for ClearLimits {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<()> {
        let key = overflow_key(self.group_id, &self.bucket);
        let row = (BUCKET_OVERFLOW_KEYSPACE, key);
        let reads = vec![row, group_fence_key(self.group_id)];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        match self.step {
            ClearStep::Row => {
                let [row, fence] = values::<2>(result)?;
                check_group_write(fence.as_deref())?;
                self.row = overflow_row(row)?;
                if self.row.is_none() {
                    return Ok(Next::Done(()));
                }
                self.step = ClearStep::Rules;
                Ok(Next::Call(self.pages.call()))
            }
            ClearStep::Rules => {
                for (_, value) in self.pages.take(result)? {
                    let rule = BackendImport::from_bytes(&value)?;
                    self.links += usize::from(links_whole(&rule, &self.bucket));
                }
                match self.pages.done() {
                    true => self.write(),
                    false => Ok(Next::Call(self.pages.call())),
                }
            }
            ClearStep::Write => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl ClearLimits {
    fn new(group_id: GroupId, bucket: &str) -> Self {
        Self {
            group_id,
            bucket: bucket.to_string(),
            step: ClearStep::Row,
            row: None,
            pages: rule_pages(group_id),
            links: 0,
        }
    }

    fn write(&mut self) -> Turn<()> {
        let row = self.row.take();
        let open = row.ok_or(ImportRuleError::Unexpected("ClearLimits"))?.open;
        self.step = ClearStep::Write;
        if self.links <= 1 {
            let key = overflow_key(self.group_id, &self.bucket);
            return Ok(Next::Call(IoCall::Delete(vec![
                (BUCKET_OVERFLOW_KEYSPACE, key),
                (IMPORT_COUNT_KEYSPACE, count_key(open)),
            ])));
        }
        let row = BucketOverflow {
            limits: None,
            open,
            failure: None,
        };
        let write = overflow_write(self.group_id, &self.bucket, &row)?;
        Ok(Next::Call(IoCall::Write(vec![write])))
    }
}

/// Stores how an opening without a new provider bucket ended, only while the same provider
/// bucket is open under limits.
#[derive(Clone, Debug, PartialEq)]
struct SettleOpening {
    group_id: GroupId,
    bucket: String,
    open: Ulid,
    /// The link that takes new files from now on; one link of several is never removed alone.
    next: Ulid,
    failure: Option<OpenFailure>,
    written: bool,
}

impl Operation for SettleOpening {
    type Output = ();
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<()> {
        let key = overflow_key(self.group_id, &self.bucket);
        Ok(Next::Call(read_row(BUCKET_OVERFLOW_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        if self.written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        self.written = true;
        let Some(mut row) = open_row(result.value()?, self.open)? else {
            return Ok(Next::Done(()));
        };
        (row.open, row.failure) = (self.next, self.failure.take());
        let write = overflow_write(self.group_id, &self.bucket, &row)?;
        Ok(Next::Call(IoCall::Write(vec![write])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// The provider bucket that takes over from the full one of `open`.
#[derive(Clone, Debug, PartialEq)]
struct NextLink {
    open: BackendImport,
    /// The files the full provider bucket keeps.
    counts: BucketCounters,
    name: String,
    /// Aruna created the provider bucket just now.
    created: bool,
    now: SystemTime,
}

/// Links the next provider bucket and sends new files there, in one transaction that reads all
/// it decides on again. Outputs `false` when the bucket, its limits or the full link changed.
#[derive(Debug, PartialEq)]
struct LinkNext {
    next: NextLink,
    now_ms: u64,
    entropy: u128,
    step: LinkStep,
    row: Option<BucketOverflow>,
    /// The mapping rules of the full link, which the new one takes over.
    mapping: Option<Value>,
    /// The new rule, whose calls join this transaction.
    create: Option<CreateImportOperation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LinkStep {
    Read,
    Create,
    Write,
}

impl Operation for LinkNext {
    type Output = bool;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn<bool> {
        let open = &self.next.open;
        let key = overflow_key(open.group_id, &open.bucket);
        Ok(Next::Call(IoCall::Read(vec![
            (BUCKET_OVERFLOW_KEYSPACE, key),
            (BACKEND_IMPORT_KEYSPACE, open.key()),
            (IMPORT_DISCOVERY_KEYSPACE, open.key()),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            LinkStep::Read => self.rows_read(values::<3>(result)?),
            LinkStep::Create => {
                let create = self.create.as_mut();
                let create = create.ok_or(ImportRuleError::Unexpected("LinkNext"))?;
                let turn = create.next(result)?;
                self.created(turn)
            }
            LinkStep::Write => {
                result.done()?;
                Ok(Next::Done(true))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        if let Some(create) = self.create.as_mut() {
            create.stamp(now_ms);
        }
    }

    fn seed(&mut self, entropy: u128) {
        self.entropy = entropy;
    }
}

impl LinkNext {
    fn new(next: NextLink) -> Self {
        Self {
            next,
            now_ms: 0,
            entropy: 0,
            step: LinkStep::Read,
            row: None,
            mapping: None,
            create: None,
        }
    }

    fn rows_read(&mut self, [row, rule, mapping]: [Option<Value>; 3]) -> Turn<bool> {
        let row = open_row(row, self.next.open.import_id)?;
        let full = |limits: BucketLimits| limits.reached(&self.next.counts);
        let row = row.filter(|row| row.limits.is_some_and(full));
        let rule = rule.as_deref().map(BackendImport::from_bytes).transpose()?;
        let rule = rule.filter(|rule| links_whole(rule, &self.next.open.bucket));
        let (Some(row), Some(rule)) = (row, rule) else {
            return Ok(Next::Done(false));
        };
        (self.row, self.mapping) = (Some(row), mapping);
        let input = CreateImportInput {
            group_id: rule.group_id,
            created_by: rule.created_by,
            backend_id: rule.backend_id,
            backend_prefix: format!("{}/", self.next.name),
            bucket: rule.bucket,
            key_prefix: String::new(),
            schedule: rule.schedule,
            write_backend_id: None,
            write_prefix: None,
            write_pattern: PLAIN_PATTERN.to_string(),
            now: self.next.now,
            move_existing: false,
            import_roots: Default::default(),
        };
        let name = self.next.name.clone();
        let mut create = CreateImportOperation::within(input)
            .bucket_ready(rule.backend_id, name, self.next.created)
            .further_link();
        create.stamp(self.now_ms);
        create.seed(self.entropy);
        let turn = create.first()?;
        self.create = Some(create);
        self.step = LinkStep::Create;
        self.created(turn)
    }

    /// Makes the calls of the new rule until it is written.
    fn created(&mut self, turn: Next<BackendImport>) -> Turn<bool> {
        match turn {
            Next::Call(call) => Ok(Next::Call(call)),
            Next::Wait => Ok(Next::Wait),
            Next::Done(rule) | Next::Then { output: rule, .. } => self.write(rule),
        }
    }

    fn write(&mut self, rule: BackendImport) -> Turn<bool> {
        let row = self.row.take();
        let row = BucketOverflow {
            open: rule.import_id,
            failure: None,
            ..row.ok_or(ImportRuleError::Unexpected("LinkNext"))?
        };
        let mut writes = vec![overflow_write(rule.group_id, &rule.bucket, &row)?];
        if let Some(mapping) = self.mapping.take() {
            writes.push((IMPORT_DISCOVERY_KEYSPACE, rule.key(), mapping));
        }
        self.step = LinkStep::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

/// Whether `rule` links `bucket` whole to a provider bucket.
pub(super) fn links_whole(rule: &BackendImport, bucket: &str) -> bool {
    rule.bucket == bucket && rule.mapped_bucket().is_some()
}

/// Whether the group is being deleted, so it needs no further provider bucket.
fn group_ended(error: &GroupWriteError) -> bool {
    matches!(error, GroupWriteError::Frozen | GroupWriteError::Deleted)
}

/// The storage of a link when Aruna can open further buckets there.
fn open_storage(group_id: GroupId, value: Option<Value>) -> Result<GroupStorage, ImportRuleError> {
    let storage = value.as_deref().map(GroupStorage::from_bytes).transpose()?;
    let storage = storage.filter(|storage| storage.group_id == group_id && !storage.disabled);
    match storage {
        Some(storage) if storage.splits() => Ok(storage),
        Some(_) => Err(ImportRuleError::Invalid(FIXED_BUCKET.to_string())),
        None => Err(ImportRuleError::Invalid(NO_STORAGE.to_string())),
    }
}

/// The overflow row while it has limits and names `open`.
fn open_row(value: Option<Value>, open: Ulid) -> Result<Option<BucketOverflow>, ConversionError> {
    let row = overflow_row(value)?;
    Ok(row.filter(|row| row.open == open && row.limits.is_some()))
}

fn overflow_row(value: Option<Value>) -> Result<Option<BucketOverflow>, ConversionError> {
    let row = value.as_deref().map(BucketOverflow::from_bytes);
    row.transpose()
}

fn overflow_write(
    group_id: GroupId,
    bucket: &str,
    row: &BucketOverflow,
) -> Result<(&'static str, Key, Value), ConversionError> {
    let key = overflow_key(group_id, bucket);
    Ok((BUCKET_OVERFLOW_KEYSPACE, key, row.to_bytes()?.into()))
}

/// The stored counts of a provider bucket; one that took no file yet has none.
fn counters(value: Option<Value>) -> Result<BucketCounters, ConversionError> {
    let counts = value.as_deref().map(BucketCounters::from_bytes);
    Ok(counts.transpose()?.unwrap_or_default())
}

/// The pages of a group's import rules, oldest first.
pub(super) fn rule_pages(group_id: GroupId) -> PrefixPages {
    let prefix = group_id.to_bytes().to_vec();
    PrefixPages::new(BACKEND_IMPORT_KEYSPACE, prefix, RULE_PAGE)
}

#[cfg(test)]
#[path = "overflow_tests.rs"]
mod tests;
