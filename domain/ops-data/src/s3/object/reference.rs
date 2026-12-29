//! Materializes a staged source as a reference version that points at the source bytes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id_mint::IdMint;
use std::collections::{HashMap, VecDeque};
use std::time::SystemTime;

use crate::connectors::descriptor::{build_source_binding, build_source_descriptor};
use crate::connectors::repository::{
    connector_reference_write, parse_secret_read, read_secret_effect, source_connector_key,
};
use crate::connectors::resolver::secret_fingerprint;
use crate::distribution::guard::{GuardError, authority_reads, write_epoch};
use crate::distribution::inventory::{
    AddedVersion, entry_of, stamp_head, stamp_version, version_written,
};
use crate::s3::object::head::{HeadMatch, match_head, match_location};
use crate::s3::object::head_source::{
    HeadSourceError, HeadSourceInput, HeadSourceOperation, HeadSourceResult,
};
use crate::s3::purge_fence::{PurgeFenceError, check_fences, fence_rows};
use crate::s3::usage::{
    RowChange, UsageCounterUpdate, UsageUpdateError, schedule_snapshot_publish,
};
use aruna_core::blob_records::{HeadAliasContext, build_transition_effects, write_version_effect};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError, StorageReadError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, ROOT_RECORD_KEYSPACE, S3_BUCKET_KEYSPACE,
    SOURCE_INDEX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::plugin_runs::SourceEvent;
use aruna_core::plugin_runs::journaled;
use aruna_core::rows::{read_row, values};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::source_connector::SourceConnector;
use aruna_core::structs::execution::staging::{
    SourceMirror, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::{PlacementPolicyError, PlacementPolicyRef};
use aruna_core::structs::storage::backend_import::WritePrecondition;
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BlobVersion, BlobVersionState, BucketInfo, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::distribution::hint::{SetHint, with_hint};
use aruna_core::structs::storage::distribution::source_root::{RootEntry, SourceRoot};
use aruna_core::structs::storage::distribution::{DistributionBinding, OriginalEpoch};
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::structs::storage::replication_queue::build_live_obligation;
use aruna_core::structs::storage::usage::UsageDelta;
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializeReferenceInput {
    pub group_id: GroupId,
    pub user_id: UserId,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub connector_id: Ulid,
    pub source_path: String,
    pub bucket: String,
    pub key: String,
    pub expected_bucket: BucketInfo,
    /// Refs the reference carries over from an object it derives from; they
    /// are unioned with the bucket default and never dropped.
    pub inherited_policies: Vec<PlacementPolicyRef>,
    /// The writer's path restrictions, which its replication obligation keeps.
    pub restrictions: Option<Vec<PathRestriction>>,
    /// Further sources of the same file: each connector of the group with the file's path there.
    pub mirrors: Vec<(SourceConnector, String)>,
    /// The import job that registers the file, recorded in its origin.
    pub job_id: Option<Ulid>,
}

#[derive(Debug, PartialEq)]
pub struct MaterializeReferenceResult {
    pub connector: SourceConnector,
    pub source_metadata: SourceMetadata,
    pub version_source: VersionSourceBinding,
    pub version_id: Ulid,
}

#[derive(Debug, Error, PartialEq)]
pub enum MaterializeReferenceError {
    #[error(transparent)]
    Head(#[from] HeadSourceError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Usage(#[from] UsageUpdateError),
    #[error(transparent)]
    Policy(#[from] PlacementPolicyError),
    #[error(transparent)]
    Purge(#[from] PurgeFenceError),
    #[error(transparent)]
    Distribution(#[from] GuardError),
    #[error("destination already exists")]
    PreconditionFailed,
}

impl From<IoError> for MaterializeReferenceError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// Heads the staged source and records it as a reference version: the head's connector and
/// its mirrors are re-checked when the version commits.
#[derive(Debug, PartialEq)]
pub struct MaterializeReferenceOperation {
    input: Option<MaterializeReferenceInput>,
    now: SystemTime,
    fresh: Ulid,
    /// What the head found, once the reference write runs.
    found: Option<(SourceConnector, SourceMetadata, VersionSourceBinding)>,
}

impl Operation for MaterializeReferenceOperation {
    type Output = MaterializeReferenceResult;
    type Error = MaterializeReferenceError;

    fn first(&mut self) -> Result<Next<MaterializeReferenceResult>, MaterializeReferenceError> {
        let input = self.input.as_ref().ok_or(StorageError::InvalidEffect)?;
        let head = HeadSourceOperation::new(HeadSourceInput {
            group_id: input.group_id,
            connector_id: input.connector_id,
            source_path: input.source_path.clone(),
        });
        Ok(Next::Call(IoCall::child(head)))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<MaterializeReferenceResult>, MaterializeReferenceError> {
        let Some((connector, source_metadata, version_source)) = self.found.take() else {
            let head = result.child::<HeadSourceResult, HeadSourceError>()??;
            return Ok(Next::Call(self.headed(head)?));
        };
        let written = result.child::<(Ulid, bool), MaterializeReferenceError>()?;
        let (version_id, _) = written?;
        Ok(Next::Done(MaterializeReferenceResult {
            connector,
            source_metadata,
            version_source,
            version_id,
        }))
    }
}

impl MaterializeReferenceOperation {
    /// `now` stamps the version and `fresh` names it unless the bucket's set hints another id.
    pub fn new(input: MaterializeReferenceInput, now: SystemTime, fresh: Ulid) -> Self {
        Self {
            input: Some(input),
            now,
            fresh,
            found: None,
        }
    }

    /// Builds the reference write from the head.
    fn headed(&mut self, head: HeadSourceResult) -> Result<IoCall, MaterializeReferenceError> {
        let input = self.input.take().ok_or(StorageError::InvalidEffect)?;
        let mut version_source = build_source_binding(
            StagingStrategy::Reference,
            &head.connector,
            &head.metadata,
            input.source_path,
            Some(input.node_id),
            Some(head.connector.connector_id),
        );
        for (connector, path) in &input.mirrors {
            let mut descriptor = build_source_descriptor(
                connector,
                &head.metadata,
                path.clone(),
                Some(input.node_id),
            );
            // A version id names one server's copy, never another's.
            descriptor.version_selector = None;
            version_source.mirrors.push(SourceMirror {
                descriptor,
                connector_id: Some(connector.connector_id),
            });
        }
        let mirror_guards = (input.mirrors.into_iter()).map(|(connector, _)| connector);
        let write = ReferenceWrite {
            preassigned_version_id: None,
            group_id: input.group_id,
            user_id: input.user_id,
            realm_id: input.realm_id,
            node_id: input.node_id,
            bucket: input.bucket,
            key: input.key,
            expected_bucket: Some(input.expected_bucket),
            version_source: version_source.clone(),
            metadata: head.metadata.clone(),
            inherited_policies: input.inherited_policies,
            restrictions: input.restrictions,
            connector_guard: Some((head.connector.clone(), head.secret_fingerprint)),
            mirror_guards: mirror_guards.collect(),
            job_id: input.job_id,
        };
        self.found = Some((head.connector, head.metadata, version_source));
        let write = WriteReferenceOperation::new(write, self.now, self.fresh);
        Ok(IoCall::child(write))
    }
}

/// One reference version to record: freshly resolved through a connector, or
/// cloned from a version that already carries the binding.
#[derive(Clone, Debug, PartialEq)]
pub struct ReferenceWrite {
    pub preassigned_version_id: Option<Ulid>,
    pub group_id: GroupId,
    pub user_id: UserId,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub key: String,
    /// The bucket as the caller saw it; `None` only checks the group.
    pub expected_bucket: Option<BucketInfo>,
    pub version_source: VersionSourceBinding,
    pub metadata: SourceMetadata,
    /// Refs unioned with the bucket default and never dropped.
    pub inherited_policies: Vec<PlacementPolicyRef>,
    /// The connector the binding was resolved through, re-checked at commit.
    pub connector_guard: Option<(SourceConnector, Option<[u8; 16]>)>,
    /// The connectors of further sources, re-checked at commit as well.
    pub mirror_guards: Vec<SourceConnector>,
    /// The writer's path restrictions, which its replication obligation keeps.
    pub restrictions: Option<Vec<PathRestriction>>,
    /// The system job that writes the reference, recorded in its origin.
    pub job_id: Option<Ulid>,
}

/// What the pending call of a reference write answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteState {
    Fence,
    Bucket,
    Authority,
    Root,
    Connector,
    Secret,
    Mirror,
    Planned,
    Pointer,
    Current,
    Match,
    Rows,
    Usage,
}

type WriteNext = Result<Next<(Ulid, bool)>, MaterializeReferenceError>;

/// Writes one reference version in one transaction. Outputs the version id and whether
/// anything changed: the same binding with the same observation at the head is kept.
#[derive(Debug, PartialEq)]
pub struct WriteReferenceOperation {
    now_ms: u64,
    ids: IdMint,
    write: ReferenceWrite,
    now: SystemTime,
    fresh: Ulid,
    state: WriteState,
    policies: Vec<PlacementPolicyRef>,
    binding: Option<DistributionBinding>,
    epoch: OriginalEpoch,
    version_id: Ulid,
    mirror: usize,
    pointer: Option<CurrentVersionPointer>,
    rows: VecDeque<Effect>,
    usage: Option<UsageCounterUpdate>,
    watch_present: bool,
    head_written: bool,
    rolled_back: bool,
    condition: WritePrecondition,
    matched_head: Option<BlobVersion>,
    /// User metadata a copy sets; a write without it stores none and keeps an equal head as is.
    user_metadata: Option<HashMap<String, String>>,
}

impl Operation for WriteReferenceOperation {
    type Output = (Ulid, bool);
    type Error = MaterializeReferenceError;

    fn first(&mut self) -> WriteNext {
        Ok(Next::Call(IoCall::Read(fence_rows(&self.write.bucket))))
    }

    fn next(&mut self, result: IoResult) -> WriteNext {
        let (bucket, key) = (self.write.bucket.clone(), self.write.key.clone());
        match self.state {
            WriteState::Fence => {
                let [purge, table] = values::<2>(result)?;
                check_fences(purge.as_deref(), table.as_deref(), (&bucket, &key), None)?;
                self.read(WriteState::Bucket, S3_BUCKET_KEYSPACE, bucket.into_bytes())
            }
            WriteState::Bucket => self.bucket_read(result.value()?),
            WriteState::Authority => {
                let [record, fence] = values::<2>(result)?;
                let binding = self.binding.as_ref().ok_or(StorageError::InvalidEffect)?;
                self.epoch = write_epoch(binding, &key, record.as_deref(), fence.as_deref())?;
                // A copied reference may name its root by digest; the set records the root.
                if let Some(digest) = self.write.version_source.descriptor.root {
                    return self.read(WriteState::Root, ROOT_RECORD_KEYSPACE, digest.to_vec());
                }
                self.named()
            }
            WriteState::Root => {
                let root = result.value()?.ok_or(StorageError::KeyNotFound)?;
                let root = SourceRoot::from_bytes(&root)?;
                let full = RootEntry::hydrate(&self.write.version_source, &root)?;
                self.write.version_source = full.ok_or(StorageError::KeyNotFound)?;
                self.named()
            }
            WriteState::Connector => {
                let (connector, _) =
                    (self.write.connector_guard.as_ref()).ok_or(StorageError::InvalidEffect)?;
                guard_record(connector, result.value()?)?;
                let read = IoCall::from(read_secret_effect(connector.connector_id, None));
                self.call(WriteState::Secret, read)
            }
            WriteState::Secret => {
                let (connector, fingerprint) =
                    (self.write.connector_guard.as_ref()).ok_or(StorageError::InvalidEffect)?;
                let current = match parse_secret_read(result.event()?, connector.connector_id) {
                    Ok(secret) => secret,
                    Err(StorageReadError::Storage(error)) => return Err(error.into()),
                    Err(StorageReadError::Conversion(error)) => return Err(error.into()),
                };
                if current.as_ref().map(secret_fingerprint) != *fingerprint {
                    return Err(StorageError::TransactionConflict.into());
                }
                self.next_mirror()
            }
            WriteState::Mirror => {
                let checked = self.mirror.checked_sub(1);
                let connector = (checked.and_then(|index| self.write.mirror_guards.get(index)))
                    .ok_or(StorageError::InvalidEffect)?;
                guard_record(connector, result.value()?)?;
                self.next_mirror()
            }
            WriteState::Planned => match Self::existing(result.value()?)? {
                Some(existing) if self.same_reference(&existing) => {
                    self.finish((self.version_id, false))
                }
                Some(_) => {
                    Err(StorageError::WriteError("planned reference version changed".into()).into())
                }
                None => self.pointer(),
            },
            WriteState::Pointer => {
                let [value, watch] = values::<2>(result)?;
                self.watch_present = watch.is_some();
                self.pointer = (value.as_ref())
                    .map(|value| CurrentVersionPointer::from_bytes(value.as_ref()))
                    .transpose()?;
                match self.pointer.as_ref() {
                    Some(pointer) => {
                        let row = VersionKey::new(&bucket, &key, pointer.version_id).to_bytes()?;
                        self.read(WriteState::Current, BLOB_VERSIONS_KEYSPACE, row)
                    }
                    None if self.condition.if_match.is_some() => {
                        Err(MaterializeReferenceError::PreconditionFailed)
                    }
                    None => self.plan_rows(None),
                }
            }
            WriteState::Current => {
                let existing = Self::existing(result.value()?)?;
                if self.condition.create_only
                    && existing
                        .as_ref()
                        .is_some_and(|version| !version.is_deleted())
                {
                    return Err(MaterializeReferenceError::PreconditionFailed);
                }
                if let Some(condition) = &self.condition.if_match {
                    match match_head(existing.as_ref(), condition) {
                        HeadMatch::Matched => {}
                        HeadMatch::Refused => {
                            return Err(MaterializeReferenceError::PreconditionFailed);
                        }
                        HeadMatch::Read(call) => {
                            self.matched_head = existing;
                            return self.call(WriteState::Match, call);
                        }
                    }
                }
                self.finish_current(existing)
            }
            WriteState::Match => {
                let condition = self
                    .condition
                    .if_match
                    .as_ref()
                    .ok_or(StorageError::InvalidEffect)?;
                if !match_location(condition, result.value()?) {
                    return Err(MaterializeReferenceError::PreconditionFailed);
                }
                let existing = self.matched_head.take();
                self.finish_current(existing)
            }
            WriteState::Rows => match result.event()? {
                Event::Storage(
                    StorageEvent::WriteResult { .. }
                    | StorageEvent::BatchWriteResult { .. }
                    | StorageEvent::DeleteResult { .. },
                ) => self.next_row(),
                other => Err(StorageError::ReadError(format!(
                    "unexpected event {} for a reference row",
                    other.label()
                ))
                .into()),
            },
            WriteState::Usage => {
                let usage = self.usage.as_mut().ok_or(StorageError::InvalidEffect)?;
                match usage.step_calls(result)? {
                    Some(call) => Ok(Next::Call(call.into_call())),
                    None => self.finish((self.version_id, true)),
                }
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn rolled_back(&mut self) {
        self.rolled_back = true;
    }

    fn abort(&mut self) -> Vec<IoCall> {
        if self.head_written && !self.rolled_back {
            return crate::s3::observe_heads(&self.write.bucket, vec![self.write.key.clone()])
                .into_iter()
                .collect();
        }
        Vec::new()
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl WriteReferenceOperation {
    /// `now` stamps the version and `fresh` names it unless the bucket's set hints another id.
    pub fn new(write: ReferenceWrite, now: SystemTime, fresh: Ulid) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            write,
            now,
            fresh,
            state: WriteState::Fence,
            policies: Vec::new(),
            binding: None,
            epoch: OriginalEpoch::default(),
            version_id: fresh,
            mirror: 0,
            pointer: None,
            rows: VecDeque::new(),
            usage: None,
            watch_present: false,
            head_written: false,
            rolled_back: false,
            condition: WritePrecondition::default(),
            matched_head: None,
            user_metadata: None,
        }
    }

    pub fn with_condition(mut self, condition: WritePrecondition) -> Self {
        self.condition = condition;
        self
    }

    pub fn with_metadata(mut self, metadata: HashMap<String, String>) -> Self {
        self.user_metadata = Some(metadata);
        self
    }

    fn finish_current(&mut self, existing: Option<BlobVersion>) -> WriteNext {
        let kept = self.write.preassigned_version_id.is_none()
            && existing
                .as_ref()
                .is_some_and(|version| self.same_reference(version));
        match self.pointer.as_ref().filter(|_| kept) {
            Some(pointer) => self.finish((pointer.version_id, false)),
            None => self.plan_rows(existing),
        }
    }

    fn call(&mut self, state: WriteState, call: IoCall) -> WriteNext {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn read(
        &mut self,
        state: WriteState,
        key_space: &'static str,
        key: impl Into<Key>,
    ) -> WriteNext {
        self.call(state, read_row(key_space, key))
    }

    /// Ends with `result`; a changed head wakes the usage snapshot and file servers after commit.
    fn finish(&self, result: (Ulid, bool)) -> WriteNext {
        if !result.1 {
            return Ok(Next::Done(result));
        }
        let mut calls = vec![IoCall::Effect(Box::new(schedule_snapshot_publish()))];
        calls.extend(crate::s3::observe_heads(
            &self.write.bucket,
            vec![self.write.key.clone()],
        ));
        Ok(Next::Then {
            output: result,
            calls,
        })
    }

    /// The bucket as read in the transaction must be the one the caller saw.
    fn bucket_read(&mut self, value: Option<Value>) -> WriteNext {
        let current = (value.as_ref())
            .map(|value| BucketInfo::from_bytes(value.as_ref()))
            .transpose()?;
        let write = &self.write;
        let unchanged = match write.expected_bucket.as_ref() {
            Some(expected) => {
                expected.group_id == write.group_id
                    && current.as_ref().map(BucketInfo::identity) == Some(expected.identity())
            }
            None => (current.as_ref()).is_some_and(|bucket| bucket.group_id == write.group_id),
        };
        if !unchanged {
            return Err(StorageError::TransactionConflict.into());
        }
        self.binding = (current.as_ref()).and_then(|bucket| bucket.distribution.clone());
        self.policies = current
            .map(|bucket| bucket.placement_policies)
            .unwrap_or_default();
        match self.binding.as_ref() {
            // Only the coordinator of the key's range writes, at its epoch; the read in the
            // write transaction conflicts with a fence set meanwhile.
            Some(binding) => {
                let reads = authority_reads(binding.set_id);
                self.call(WriteState::Authority, IoCall::Read(reads))
            }
            None => self.named(),
        }
    }

    /// Names the version and starts the connector checks.
    fn named(&mut self) -> WriteNext {
        let hint = self.binding.as_ref().map(DistributionBinding::hint);
        if let (Some(hint), Some(planned)) = (hint, self.write.preassigned_version_id)
            && SetHint::of_version(planned) != hint
        {
            return Err(StorageError::WriteError(
                "planned reference version lacks the set hint".into(),
            )
            .into());
        }
        self.version_id = match (self.write.preassigned_version_id, hint) {
            (Some(planned), _) => planned,
            (None, Some(hint)) => with_hint(self.fresh, hint),
            (None, None) => self.fresh,
        };
        let inherited = self.write.inherited_policies.iter().copied();
        self.policies.extend(inherited);
        match self.write.connector_guard.as_ref() {
            Some((connector, _)) => {
                let key = source_connector_key(connector.group_id, connector.connector_id);
                self.read(WriteState::Connector, SOURCE_INDEX_KEYSPACE, key)
            }
            None => self.next_mirror(),
        }
    }

    /// Re-reads the next mirror connector, or goes on to the head once all are checked.
    fn next_mirror(&mut self) -> WriteNext {
        let Some(connector) = self.write.mirror_guards.get(self.mirror) else {
            return self.versions();
        };
        let key = source_connector_key(connector.group_id, connector.connector_id);
        self.mirror += 1;
        self.read(WriteState::Mirror, SOURCE_INDEX_KEYSPACE, key)
    }

    /// A planned version is read first; otherwise the current head.
    fn versions(&mut self) -> WriteNext {
        let (bucket, key) = (&self.write.bucket, &self.write.key);
        match self.write.preassigned_version_id {
            Some(_) => {
                let row = VersionKey::new(bucket, key, self.version_id).to_bytes()?;
                self.read(WriteState::Planned, BLOB_VERSIONS_KEYSPACE, row)
            }
            None => self.pointer(),
        }
    }

    fn pointer(&mut self) -> WriteNext {
        let head = BlobHeadKey::new(&self.write.bucket, &self.write.key).to_bytes()?;
        let reads = vec![
            (BLOB_HEAD_KEYSPACE, head.into()),
            crate::s3::watch_entry(&self.write.bucket, &self.write.key)?,
        ];
        self.call(WriteState::Pointer, IoCall::Read(reads))
    }

    /// Whether `version` already references the same source with the same observation, and
    /// carries the metadata this write sets.
    fn same_reference(&self, version: &BlobVersion) -> bool {
        matches!(
            &version.state,
            BlobVersionState::Reference { source, cached_metadata, .. }
                if RootEntry::same_source(source, &self.write.version_source)
                    && source_metadata_matches(cached_metadata, &self.write.metadata)
                    && self.user_metadata.as_ref().is_none_or(|set| *set == version.metadata)
        )
    }

    /// The rows of a new head version, in write order, and its usage update.
    fn plan_rows(&mut self, existing: Option<BlobVersion>) -> WriteNext {
        let write = &self.write;
        // An offered directory observation is charged only while it is the head.
        let released =
            (existing.as_ref()).and_then(|version| version.offered_size(&write.bucket, &write.key));
        let was_live = existing.is_some_and(|version| !version.is_deleted());
        let (version_id, life_id) = (self.version_id, self.ids.mint(self.now_ms));
        let pointer = self.pointer.as_ref();
        let next_pointer = CurrentVersionPointer::next_live_inherit(pointer, version_id, life_id)?;
        let next_pointer = stamp_head(next_pointer, self.binding.as_ref(), self.epoch);
        let generation = next_pointer.generation;
        let alias = HeadAliasContext::new(
            write.realm_id,
            write.group_id,
            write.node_id,
            &write.bucket,
            &write.key,
        );
        let mut rows: VecDeque<Effect> =
            build_transition_effects(&alias, Some(next_pointer), None)?
                .into_iter()
                .collect();
        self.head_written = true;
        if self.watch_present {
            self.watch_present = false;
            let (key_space, key) = crate::s3::watch_entry(&write.bucket, &write.key)?;
            rows.push_back(Effect::Storage(StorageEffect::Delete {
                key_space,
                key,
                txn_id: None,
            }));
        }
        let version_key = VersionKey::new(&write.bucket, &write.key, version_id);
        let version = BlobVersion::reference(
            write.version_source.clone(),
            write.metadata.clone(),
            self.now,
            write.user_id,
            self.now,
        )
        .with_origin(Some(VersionOrigin::Source {
            job_id: write.job_id,
        }))
        .with_metadata(self.user_metadata.clone().unwrap_or_default())
        .with_policies(std::mem::take(&mut self.policies))?;
        let version = stamp_version(version, self.binding.as_ref(), generation, self.epoch);
        let now_ms = self
            .now
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
        let uploaded = SourceEvent::data_uploaded(
            (write.realm_id, write.group_id, write.node_id),
            (&write.bucket, &write.key),
            version_id,
            Some(write.user_id),
            now_ms,
        );
        let effect = write_version_effect(&version_key, &version)?;
        rows.push_back(journaled(effect, &uploaded)?);
        for (key_space, key, value) in connector_reference_write(&version, &version_key)? {
            rows.push_back(Effect::Storage(StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id: None,
            }));
        }
        // The obligation commits with the version, so its fan-out survives a crash.
        let auth = AuthContext {
            user_id: write.user_id,
            realm_id: write.realm_id,
            path_restrictions: write.restrictions.clone(),
            session: None,
        };
        rows.push_back(build_live_obligation(
            write.node_id,
            auth,
            write.bucket.clone(),
            write.key.clone(),
            version_id,
            false,
            None,
        )?);
        let referenced_bytes = write.metadata.content_length;
        let added = AddedVersion {
            version_id,
            epoch: version.original_epoch,
            generation,
            entry: entry_of(&version, referenced_bytes),
        };
        let mut inventory = version_written(self.binding.as_ref(), &write.key, added, true);
        if let Some(change) = inventory.as_mut() {
            // This member checks the source root when it takes the range back.
            change.root = version.source_binding().and_then(RootEntry::of);
        }
        let usage = UsageCounterUpdate::for_group(
            write.group_id,
            UsageDelta {
                objects: if was_live { 0 } else { 1 },
                referenced_bytes: i128::from(referenced_bytes) - i128::from(released.unwrap_or(0)),
                ..Default::default()
            },
        )
        .in_bucket(&write.bucket, RowChange::AddedVersion)
        .with_inventory(inventory);
        self.usage = (!usage.is_noop()).then_some(usage);
        self.rows = rows;
        self.next_row()
    }

    /// Writes the next planned row, then runs the usage update, then commits.
    fn next_row(&mut self) -> WriteNext {
        if let Some(row) = self.rows.pop_front() {
            return self.call(WriteState::Rows, IoCall::from(row));
        }
        match self.usage.as_mut() {
            Some(usage) => {
                let call = usage.start_calls(self.ids.mint(self.now_ms)).into_call();
                self.call(WriteState::Usage, call)
            }
            None => self.finish((self.version_id, true)),
        }
    }

    fn existing(value: Option<Value>) -> Result<Option<BlobVersion>, ConversionError> {
        (value.as_ref())
            .map(|value| BlobVersion::from_bytes(value.as_ref()))
            .transpose()
    }
}

/// The connector record must be unchanged since it was resolved.
fn guard_record(
    resolved: &SourceConnector,
    value: Option<Value>,
) -> Result<(), MaterializeReferenceError> {
    let current = (value.as_ref())
        .map(|value| SourceConnector::from_bytes(value.as_ref()))
        .transpose()?;
    match current.as_ref() == Some(resolved) {
        true => Ok(()),
        false => Err(StorageError::TransactionConflict.into()),
    }
}

fn source_metadata_matches(left: &SourceMetadata, right: &SourceMetadata) -> bool {
    left.content_length == right.content_length
        && left.content_type == right.content_type
        && left.etag == right.etag
        && left.last_modified == right.last_modified
}

#[cfg(test)]
#[path = "reference_tests.rs"]
mod tests;
