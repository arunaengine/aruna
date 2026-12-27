//! Creates a bucket record and counts the new bucket in the node usage stats. A mapped create
//! also links the bucket to its own provider bucket on the group default storage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::imports::ImportRuleError;
use crate::s3::imports::create::{CreateImportInput, CreateImportOperation};
use crate::s3::usage::{
    RowChange, UsageCounterUpdate, UsageUpdateError, schedule_snapshot_publish,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::BlobEffect;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BUCKET_CREATION_KEYSPACE, BUCKET_OVERFLOW_KEYSPACE, GROUP_KEYSPACE,
    OFFERED_DIRECTORY_KEYSPACE, S3_BUCKET_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
    STORAGE_ROUTING_KEYSPACE, TABLE_BUCKET_KEYSPACE, TABLE_GROUP_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{StagedCall, outside_answer, read_row};
use aruna_core::structs::execution::offered_directory::OfferedDirectory;
use aruna_core::structs::identity::group::Group;
use aruna_core::structs::identity::group_delete::check_group_write;
use aruna_core::structs::storage::backend_import::BackendImport;
use aruna_core::structs::storage::backend_import::PLAIN_PATTERN;
use aruna_core::structs::storage::blob::{BackendRef, BucketInfo};
use aruna_core::structs::storage::group_backend::{
    BUCKET_DELETING, GroupStorage, template_bucket, valid_bucket,
};
use aruna_core::structs::storage::overflow::{BucketLimits, BucketOverflow, overflow_key};
use aruna_core::structs::storage::routing::{GroupStorageRouting, RoutingTarget};
use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key, group_key};
use aruna_core::structs::storage::usage::UsageDelta;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, Value};
use aruna_ops_identity::groups::backends::backend_key;
use aruna_ops_identity::groups::backends::place::connect_bucket;
use aruna_ops_identity::groups::fence::group_fence_key;
use aruna_ops_identity::groups::storage_routing::routing_key;
use thiserror::Error;

/// Rules one scan page of the automatic link check reads.
const LINK_PAGE: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateBucketState {
    CheckExists,
    ReadRouting,
    ReadStorage,
    ScanLinks,
    Ensure,
    CreateBucket,
    UpdateUsage,
    Link,
    WriteLimits,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateBucketError {
    #[error(transparent)]
    GroupWrite(#[from] aruna_core::structs::identity::group_delete::GroupWriteError),
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("Bucket already exists")]
    BucketAlreadyExists,
    #[error("the provider bucket could not be linked: {0}")]
    ProviderBucket(ImportRuleError),
    #[error(transparent)]
    UsageUpdateError(#[from] UsageUpdateError),
    #[error("CreateBucket failed")]
    CreateBucketFailed,
    #[error("a table bucket cannot be distributed")]
    TableDistributed,
}

impl From<IoError> for CreateBucketError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type Turn = Result<Next<BucketInfo>, CreateBucketError>;

#[derive(Debug, PartialEq)]
pub struct CreateBucketOperation {
    now_ms: u64,
    entropy: u128,
    ids: IdMint,
    bucket: String,
    bucket_info: BucketInfo,
    state: CreateBucketState,
    usage_update: Option<UsageCounterUpdate>,
    /// Looks for a provider bucket to link; only user creates opt in, never mirrors.
    mapped: bool,
    /// The automatic link, whose calls join this transaction.
    link: Option<CreateImportOperation>,
    /// The limits the group default gives the provider buckets of the new bucket.
    limits: Option<BucketLimits>,
    /// The group storage and provider bucket of the automatic link.
    provider: Option<(ulid::Ulid, String)>,
    /// A mapped create checks outside the transaction first, so the ensure runs before it.
    preflight: bool,
    /// The provider bucket ensured before the transaction, and whether Aruna created it.
    ensured: Option<(ulid::Ulid, String, bool)>,
    /// Registers the bucket as a table bucket in its creation transaction.
    table: bool,
    /// The local directory the bucket offers, registered in its creation transaction.
    offered_root: Option<String>,
}

impl Operation for CreateBucketOperation {
    type Output = BucketInfo;
    type Error = CreateBucketError;

    fn first(&mut self) -> Turn {
        self.state = CreateBucketState::CheckExists;
        let key: Key = self.bucket.as_bytes().into();
        Ok(Next::Call(self.staged(IoCall::Read(vec![
            (S3_BUCKET_KEYSPACE, key),
            group_fence_key(self.bucket_info.group_id),
        ]))))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        let result = match self.preflight {
            true => outside_answer(result)?,
            false => result,
        };
        match self.state {
            CreateBucketState::CheckExists => self.handle_bucket_checked(result.values()?),
            CreateBucketState::ReadRouting => self.routing_read(result.value()?),
            CreateBucketState::ReadStorage => self.storage_read(result.values()?),
            CreateBucketState::ScanLinks => {
                let (rows, next) = result.page()?;
                self.links_scanned(rows, next)
            }
            CreateBucketState::Ensure => self.bucket_ensured(result.event()?),
            CreateBucketState::CreateBucket => {
                result.done()?;
                self.handle_bucket_created()
            }
            CreateBucketState::UpdateUsage => self.handle_usage_update(result),
            CreateBucketState::Link => {
                let link = self.link.as_mut();
                let link = link.ok_or(CreateBucketError::CreateBucketFailed)?;
                let turn = link.next(result);
                self.linked(turn)
            }
            CreateBucketState::WriteLimits => {
                result.done()?;
                // An imported file fills a provider bucket without a wake, so the schedule looks
                // at the limits from now on.
                let wake = TaskEffect::ShortenTimer {
                    key: TaskKey::RunBackendImports,
                    after: std::time::Duration::ZERO,
                };
                self.created(vec![IoCall::task(wake)])
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        if let Some(link) = self.link.as_mut() {
            link.stamp(now_ms);
        }
    }

    fn seed(&mut self, entropy: u128) {
        self.entropy = entropy;
        self.ids = IdMint::new(entropy);
        if let Some(link) = self.link.as_mut() {
            link.seed(entropy.wrapping_add(1));
        }
    }
}

impl CreateBucketOperation {
    pub fn new(bucket: String, bucket_info: BucketInfo) -> Self {
        Self {
            now_ms: 0,
            entropy: 0,
            ids: IdMint::default(),
            bucket,
            bucket_info,
            state: CreateBucketState::CheckExists,
            usage_update: None,
            mapped: false,
            link: None,
            limits: None,
            provider: None,
            preflight: false,
            ensured: None,
            table: false,
            offered_root: None,
        }
    }

    /// Creates a table bucket: its registration commits with the bucket, bound to its incarnation.
    pub fn as_table(mut self) -> Self {
        self.table = true;
        self
    }

    /// Creates the read-only bucket of the offered directory `root`; its offer commits with it.
    pub(crate) fn offering(mut self, root: String) -> Self {
        self.offered_root = Some(root);
        self
    }

    /// Links a new bucket to its own provider bucket when the group default storage sets a
    /// `bucket_template`.
    pub fn mapped(mut self) -> Self {
        self.mapped = true;
        self.preflight = true;
        self
    }

    /// A check before the transaction runs outside it; the transaction checks again.
    fn staged(&self, call: IoCall) -> IoCall {
        match self.preflight {
            true => StagedCall::Outside(call).into_call(),
            false => call,
        }
    }

    /// Ends the checks: before the transaction with the provider bucket's ensure, else with
    /// the bucket write.
    fn checked(&mut self) -> Turn {
        if !self.preflight {
            return self.write_bucket();
        }
        let Some((backend_id, bucket)) = self.provider.clone() else {
            return self.restart();
        };
        self.state = CreateBucketState::Ensure;
        Ok(Next::Call(connect_bucket(BlobEffect::EnsureBucket {
            backend: BackendRef::Group(backend_id),
            bucket,
            unused: false,
        })))
    }

    fn bucket_ensured(&mut self, event: Event) -> Turn {
        let failed =
            |reason: String| CreateBucketError::ProviderBucket(ImportRuleError::Invalid(reason));
        match event.into_blob() {
            Ok(BlobEvent::BucketReady { created, .. }) => {
                let provider = self.provider.clone();
                let (backend_id, bucket) = provider.ok_or(CreateBucketError::CreateBucketFailed)?;
                self.ensured = Some((backend_id, bucket, created));
                self.restart()
            }
            Ok(BlobEvent::Error(error)) => Err(failed(error.reason())),
            _ => Err(CreateBucketError::ProviderBucket(
                ImportRuleError::Unexpected("Ensure"),
            )),
        }
    }

    /// Runs every check again in the transaction, which opens with its first read.
    fn restart(&mut self) -> Turn {
        self.preflight = false;
        self.provider = None;
        self.first()
    }

    fn handle_bucket_checked(&mut self, values: Vec<Option<Value>>) -> Turn {
        let [value, fence] = <[_; 2]>::try_from(values).map_err(|_| {
            aruna_core::structs::identity::group_delete::GroupWriteError::Unexpected
        })?;
        check_group_write(fence.as_deref())?;
        if value.is_some() {
            return Err(CreateBucketError::BucketAlreadyExists);
        }
        if self.mapped {
            self.state = CreateBucketState::ReadRouting;
            let key = routing_key(self.bucket_info.group_id);
            return Ok(Next::Call(
                self.staged(read_row(STORAGE_ROUTING_KEYSPACE, key)),
            ));
        }
        self.write_bucket()
    }

    fn routing_read(&mut self, value: Option<Value>) -> Turn {
        let routing = value
            .map(|value| GroupStorageRouting::from_bytes(&value))
            .transpose()?;
        match routing.and_then(|routing| routing.default_target) {
            Some(RoutingTarget::Backend(BackendRef::Group(backend_id))) => {
                self.state = CreateBucketState::ReadStorage;
                let group = self.bucket_info.group_id.to_bytes().to_vec().into();
                Ok(Next::Call(self.staged(IoCall::Read(vec![
                    (STORAGE_BACKEND_KEYSPACE, backend_key(backend_id)),
                    (GROUP_KEYSPACE, group),
                ]))))
            }
            _ => self.checked(),
        }
    }

    fn storage_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let mut values = values.into_iter();
        let (storage, group) = (values.next().flatten(), values.next().flatten());
        let storage = storage.map(|value| GroupStorage::from_bytes(&value));
        let group = group.map(|value| Group::from_bytes(&value));
        let (Some(storage), group) = (storage.transpose()?, group.transpose()?) else {
            return self.checked();
        };
        let name = group.map(|group| group.display_name).unwrap_or_default();
        if let (Some(template), false, true) = (
            storage.bucket_template(),
            storage.disabled,
            storage.group_id == self.bucket_info.group_id,
        ) {
            let provider = template_bucket(&template, &self.bucket, &name);
            // The whole name must be one S3 bucket; a group name with `/` or `_` is refused.
            if !valid_bucket(&provider) {
                let reason = format!("the bucket template gives `{provider}`, no S3 bucket name");
                return Err(CreateBucketError::ProviderBucket(ImportRuleError::Invalid(
                    reason,
                )));
            }
            // The check would make the bucket again or leave a test object in it.
            if storage.bucket_state(&provider) == Some(BUCKET_DELETING) {
                let reason =
                    format!("Bucket `{provider}` is still being removed. Try again in a minute.");
                return Err(CreateBucketError::ProviderBucket(
                    ImportRuleError::Conflict(reason),
                ));
            }
            self.provider = Some((storage.backend_id, provider.clone()));
            if self.preflight {
                return self.scan_links(None);
            }
            let ensured = self.ensured.clone();
            let Some((_, _, created)) = ensured.filter(|(backend_id, bucket, _)| {
                (*backend_id, bucket.as_str()) == (storage.backend_id, provider.as_str())
            }) else {
                let reason = "the group storage changed during the create; try again".to_string();
                return Err(CreateBucketError::ProviderBucket(
                    ImportRuleError::Conflict(reason),
                ));
            };
            let input = CreateImportInput {
                group_id: storage.group_id,
                created_by: self.bucket_info.created_by,
                backend_id: storage.backend_id,
                backend_prefix: format!("{provider}/"),
                bucket: self.bucket.clone(),
                key_prefix: String::new(),
                schedule: None,
                write_backend_id: None,
                write_prefix: None,
                write_pattern: PLAIN_PATTERN.to_string(),
                now: self.bucket_info.created_at,
                move_existing: false,
                import_roots: Default::default(),
            };
            let link = CreateImportOperation::within(input);
            let mut link = link.bucket_ready(storage.backend_id, provider, created);
            link.stamp(self.now_ms);
            link.seed(self.entropy.wrapping_add(1));
            self.link = Some(link);
            self.limits = storage.bucket_limits();
            return self.scan_links(None);
        }
        self.checked()
    }

    /// Reads the group's rules, so no automatic link takes a provider bucket a rule uses.
    fn scan_links(&mut self, start: Option<Key>) -> Turn {
        self.state = CreateBucketState::ScanLinks;
        Ok(Next::Call(self.staged(IoCall::Page {
            space: BACKEND_IMPORT_KEYSPACE,
            prefix: self.bucket_info.group_id.to_bytes().to_vec().into(),
            after: start,
            limit: LINK_PAGE,
        })))
    }

    fn links_scanned(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        let (backend_id, provider) = self
            .provider
            .clone()
            .ok_or(CreateBucketError::CreateBucketFailed)?;
        for (_, value) in values {
            let rule = BackendImport::from_bytes(&value)?;
            if rule.uses_bucket(backend_id, &provider) {
                let reason = format!(
                    "provider bucket `{provider}` is linked to `{}`",
                    rule.bucket
                );
                return Err(CreateBucketError::ProviderBucket(
                    ImportRuleError::Conflict(reason),
                ));
            }
        }
        match next {
            Some(next) => self.scan_links(Some(next)),
            None => self.checked(),
        }
    }

    fn write_bucket(&mut self) -> Turn {
        // Every creation, a replicated one too, gets a fresh id for its delete trail.
        let creation = self.ids.mint(self.now_ms).to_bytes();
        if let Some(binding) = self.bucket_info.distribution.as_mut() {
            // A member binds this exact incarnation, so a later bucket of the name never passes.
            binding.incarnation = u128::from_be_bytes(creation);
        }
        let bytes = self.bucket_info.to_bytes()?;
        self.state = CreateBucketState::CreateBucket;
        let key: Key = self.bucket.as_bytes().into();
        let mut writes = vec![
            (S3_BUCKET_KEYSPACE, key.clone(), bytes.into()),
            (BUCKET_CREATION_KEYSPACE, key, creation.to_vec().into()),
        ];
        if self.table {
            if self.bucket_info.distribution.is_some() {
                return Err(CreateBucketError::TableDistributed);
            }
            let table = TableBucket {
                incarnation: u128::from_be_bytes(creation),
                created_at_ms: self.now_ms,
                created_by: self.bucket_info.created_by,
            };
            let row = (TABLE_BUCKET_KEYSPACE, bucket_key(&self.bucket).into());
            writes.push((row.0, row.1, table.to_bytes()?.into()));
            // The group's listing pages this index, never another group's registrations.
            let index = group_key(self.bucket_info.group_id, &self.bucket);
            let index = (TABLE_GROUP_KEYSPACE, index.into(), Vec::new().into());
            writes.push(index);
        }
        if let Some(root) = self.offered_root.clone() {
            let offer = OfferedDirectory {
                bucket: self.bucket.clone(),
                group_id: self.bucket_info.group_id,
                root,
                created_at: self.bucket_info.created_at,
                created_by: self.bucket_info.created_by,
            };
            let key: Key = self.bucket.as_bytes().into();
            writes.push((OFFERED_DIRECTORY_KEYSPACE, key, offer.to_bytes()?.into()));
        }
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn handle_bucket_created(&mut self) -> Turn {
        let mut update = UsageCounterUpdate::for_group(
            self.bucket_info.group_id,
            UsageDelta {
                buckets: 1,
                ..Default::default()
            },
        )
        .in_bucket(&self.bucket, RowChange::Kept);
        self.state = CreateBucketState::UpdateUsage;
        let call = update.start_calls(self.ids.mint(self.now_ms)).into_call();
        self.usage_update = Some(update);
        Ok(Next::Call(call))
    }

    fn handle_usage_update(&mut self, result: IoResult) -> Turn {
        let update = self.usage_update.as_mut();
        let update = update.ok_or(CreateBucketError::CreateBucketFailed)?;
        if let Some(call) = update.step_calls(result)? {
            return Ok(Next::Call(call.into_call()));
        }
        match self.link.as_mut() {
            Some(link) => {
                self.state = CreateBucketState::Link;
                let turn = link.first();
                self.linked(turn)
            }
            None => self.created(Vec::new()),
        }
    }

    /// Makes the link's calls in this transaction until it is done; its failure aborts the
    /// whole create.
    fn linked(&mut self, turn: Result<Next<BackendImport>, ImportRuleError>) -> Turn {
        match turn.map_err(CreateBucketError::ProviderBucket)? {
            Next::Call(call) => Ok(Next::Call(call)),
            Next::Wait => Ok(Next::Wait),
            // A rule nested in this transaction has no calls of its own after the commit.
            Next::Done(rule) | Next::Then { output: rule, .. } => self.write_limits(rule),
        }
    }

    /// Commits the limits of the group default with the link, which takes the first files.
    fn write_limits(&mut self, rule: BackendImport) -> Turn {
        let Some(limits) = self.limits.take() else {
            return self.created(Vec::new());
        };
        let row = BucketOverflow {
            limits: Some(limits),
            open: rule.import_id,
            failure: None,
        };
        let key = overflow_key(rule.group_id, &rule.bucket);
        let row = (BUCKET_OVERFLOW_KEYSPACE, key, row.to_bytes()?.into());
        self.state = CreateBucketState::WriteLimits;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn created(&mut self, mut calls: Vec<IoCall>) -> Turn {
        calls.push(schedule_snapshot_publish().into());
        Ok(Next::Then {
            output: self.bucket_info.clone(),
            calls,
        })
    }
}

#[cfg(test)]
#[path = "mapped_create_tests.rs"]
mod mapped_tests;

#[cfg(test)]
#[path = "create_tests.rs"]
mod test;
