//! Starts a multipart upload, gating placement and pinning the backend on the upload record.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::distribution::guard::write_authority;
use crate::distribution::guard::{GuardError, WriteAuthority, authority_reads, check_authority};
use crate::distribution::inventory::{InventoryChange, InventoryError, InventoryUpdate};
use crate::s3::object::put::abe::{abe_reads, keyed, parse_abe};
use crate::s3::object::put::plain::{pick_place, places_call, same_name_path};
use crate::s3::purge_fence::{PurgeFenceError, check_fence_row, fence_key};
use crate::s3::usage::upload_count;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ABE_PENDING_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, BUCKET_KEY_KEYSPACE, PURGE_FENCE_KEYSPACE,
    S3_BUCKET_KEYSPACE, STORAGE_BACKEND_KEYSPACE, UPLOAD_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{StagedCall, outside_answer, read_row};
use aruna_core::structs::checksum::ChecksumAlgorithm;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::abe::{AbeEffect, AbeEvent, EnvelopePlan, ObjectEnvelope};
use aruna_core::structs::storage::backend_import::PlainPath;
use aruna_core::structs::storage::blob::{BackendRef, BucketIdentity, BucketInfo, ResolvedBackend};
use aruna_core::structs::storage::encryption::{
    BucketEncryption, BucketKeyError, BucketKeyRecord, SealPlan,
};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::multipart::{
    BackendUpload, MultipartChecksumHint, MultipartChecksumType, MultipartUpload,
    MultipartUploadStatus, UploadEncryption,
};
use aruna_core::structs::storage::routing::{
    PlainTarget, RoutingError, RoutingSnapshot, resolve_backend,
};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::backends::{BackendFenceError, backend_key};
use aruna_ops_identity::placement::policy::gate::{
    GateContext, GatedBucket, PolicyGateError, PolicyGateOutcome, gate_decision, write_gate,
};
use aruna_ops_identity::placement::policy::read::ReadPolicyError;
use std::collections::HashMap;
use std::time::{Duration, SystemTime};
use thiserror::Error;
use ulid::Ulid;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateMultipartInput {
    pub bucket: String,
    pub key: String,
    pub group_id: GroupId,
    pub created_by: UserId,
    pub checksum_hint: Option<MultipartChecksumHint>,
    /// Routing inputs; the resolved backend is pinned on the upload record so
    /// every part and the composed object follow it.
    pub routing: RoutingSnapshot,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateMultipartResult {
    pub record: MultipartUpload,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateMultipartState {
    ReadGateBucket,
    ReadBucketKey,
    PolicyGate,
    /// Reads a distributed bucket's record: uploads open only on the key's coordinator.
    ReadRecord,
    CheckOpenFence,
    ReadPlainOwner,
    StatPlain,
    OpenUpload,
    ReadAbe,
    CreateEnvelope,
    CheckPurgeFence,
    /// Rereads the binding, record and fence of a distributed bucket in the transaction.
    CheckAuthority,
    FenceBackend,
    CheckSettings,
    WriteUpload,
    /// Books the new record on the bucket's open upload count.
    CountUpload,
    /// Opens the upload in the upload inventory of a distributed bucket.
    CountInventory,
    WritePending,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateMultipartError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error("{}", aruna_core::structs::storage::routing::UNMAPPED_KEY)]
    Unmapped,
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    Distribution(#[from] GuardError),
    #[error("State [{state:?}] invalid: expected [{expected:?}] - received [{received}]")]
    InvalidStateEvent {
        state: CreateMultipartState,
        expected: &'static str,
        received: &'static str,
    },
    #[error(transparent)]
    RoutingFailed(#[from] RoutingError),
    #[error(transparent)]
    BackendFenceError(#[from] BackendFenceError),
    #[error(transparent)]
    PolicyGateError(#[from] PolicyGateError),
    #[error(transparent)]
    PurgeFence(#[from] PurgeFenceError),
    #[error("CreateMultipartUpload failed")]
    CreateUploadFailed,
    #[error(transparent)]
    BlobError(#[from] BlobError),
    #[error(transparent)]
    BucketKey(#[from] BucketKeyError),
    #[error("an encrypted upload cannot check a full-object {0} checksum")]
    UnsupportedChecksum(&'static str),
    #[error(transparent)]
    Inventory(#[from] InventoryError),
}

impl From<IoError> for CreateMultipartError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

#[derive(Debug, PartialEq)]
pub struct CreateMultipartOperation {
    now_ms: u64,
    ids: IdMint,
    input: CreateMultipartInput,
    /// Chosen before the provider upload opens, so its cleanup row can name the record.
    upload_id: Ulid,
    state: CreateMultipartState,
    resolved: Option<ResolvedBackend>,
    record: Option<MultipartUpload>,
    metadata: HashMap<String, String>,
    /// Destination details of this node. Absent fails every governed upload
    /// closed and leaves the ungoverned path untouched.
    gate_context: Option<GateContext>,
    /// Refs and subject the gate admitted, stored on the upload record so every
    /// part and the completion inherit exactly what was evaluated here.
    stored_policies: Vec<PlacementPolicyRef>,
    stored_subject: u64,
    /// The provider upload opened for this record; aborted unless a commit may own it.
    backend_upload: Option<BackendUpload>,
    /// The commit was sent: a failure from here on may still have committed the record.
    committing: bool,
    /// The plain path and version id a same-name upload checks before it opens.
    plain: Option<PlainPath>,
    /// The provider buckets that may hold the key, until their records pick the plain path.
    places: Vec<PlainTarget>,
    /// The file at the plain path may be replaced: the rule recorded it for this key.
    plain_owned: bool,
    /// Bucket and settings read before the gate, kept until the key record completes the plan.
    settings: Option<(Option<BucketInfo>, BucketEncryption)>,
    /// The bucket the upload opens in; its record commits only while this bucket is there.
    opened_in: Option<BucketIdentity>,
    encryption: Option<UploadEncryption>,
    /// The pending envelope of an encrypted upload, stored beside its record.
    envelope: Option<ObjectEnvelope>,
    /// The inventory update of a distributed bucket, opened with the upload record.
    inventory: Option<InventoryUpdate>,
    /// The bucket's distribution binding; only the key's coordinator opens an upload.
    binding: Option<aruna_core::structs::storage::distribution::DistributionBinding>,
    /// The coordinator authority read before the transaction, checked again inside it.
    authority: Option<WriteAuthority>,
}

type Turn = Result<Next<CreateMultipartResult>, CreateMultipartError>;

impl Operation for CreateMultipartOperation {
    type Output = CreateMultipartResult;
    type Error = CreateMultipartError;

    fn first(&mut self) -> Turn {
        self.upload_id = self.ids.mint(self.now_ms);
        // Routing is fallible, so it resolves before a transaction exists to abort.
        let routing = &self.input.routing;
        self.resolved = Some(resolve_backend(
            routing,
            &self.input.bucket,
            &self.input.key,
        )?);
        // The destination default is read before the upload exists, so no part
        // can ever be written under a rule this node was never admitted for.
        let key: Key = self.input.bucket.as_bytes().to_vec().into();
        let reads = vec![
            (S3_BUCKET_KEYSPACE, key.clone()),
            (BUCKET_ENCRYPTION_KEYSPACE, key),
        ];
        self.call(
            CreateMultipartState::ReadGateBucket,
            outside(IoCall::Read(reads)),
        )
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            CreateMultipartState::ReadGateBucket => {
                self.handle_gate_bucket(outside_answer(result)?.values()?)
            }
            CreateMultipartState::ReadBucketKey => {
                self.handle_bucket_key(outside_answer(result)?.value()?)
            }
            CreateMultipartState::PolicyGate => self.finish_gate(result),
            CreateMultipartState::ReadRecord => {
                self.record_checked(outside_answer(result)?.values()?)
            }
            CreateMultipartState::CheckOpenFence => {
                self.open_upload(outside_answer(result)?.value()?)
            }
            CreateMultipartState::ReadPlainOwner => {
                self.plain_owner(outside_answer(result)?.values()?)
            }
            CreateMultipartState::StatPlain => self.plain_stat(result.event()?),
            CreateMultipartState::OpenUpload => self.upload_opened(result.event()?),
            CreateMultipartState::ReadAbe => {
                let values = outside_answer(result)?.values()?;
                self.abe_read(keyed(&values))
            }
            CreateMultipartState::CreateEnvelope => self.envelope_created(result.event()?),
            CreateMultipartState::CheckPurgeFence => self.fence_checked(result.value()?),
            CreateMultipartState::CheckAuthority => self.authority_checked(result.values()?),
            CreateMultipartState::FenceBackend => self.backend_fenced(result.value()?),
            CreateMultipartState::CheckSettings => self.settings_checked(result.values()?),
            CreateMultipartState::WriteUpload => {
                result.done()?;
                self.record_written()
            }
            CreateMultipartState::CountUpload => {
                result.done()?;
                self.upload_counted()
            }
            CreateMultipartState::CountInventory => self.inventory_counted(result),
            CreateMultipartState::WritePending => {
                result.done()?;
                self.created()
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    /// An opened provider upload goes, unless a commit was sent that may own it.
    fn abort(&mut self) -> Vec<IoCall> {
        let opened = self.backend_upload.take().filter(|_| !self.committing);
        let calls = opened.map(|backend_upload| {
            let abort = BlobEffect::AbortUpload {
                backend_upload: Box::new(backend_upload),
            };
            IoCall::from(Effect::blob(abort))
        });
        calls.into_iter().collect()
    }

    /// A refused commit recorded nothing, so the abort releases the provider upload again.
    fn rolled_back(&mut self) {
        self.committing = false;
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl CreateMultipartOperation {
    pub fn new(input: CreateMultipartInput) -> Self {
        Self {
            input,
            upload_id: Ulid::nil(),
            now_ms: 0,
            ids: IdMint::default(),
            state: CreateMultipartState::ReadGateBucket,
            resolved: None,
            record: None,
            metadata: HashMap::new(),
            gate_context: None,
            stored_policies: Vec::new(),
            stored_subject: 0,
            backend_upload: None,
            committing: false,
            plain: None,
            places: Vec::new(),
            plain_owned: false,
            settings: None,
            opened_in: None,
            encryption: None,
            envelope: None,
            inventory: None,
            binding: None,
            authority: None,
        }
    }

    pub fn with_metadata(mut self, metadata: HashMap<String, String>) -> Self {
        self.metadata = metadata;
        self
    }

    /// The destination this upload is evaluated against. Omitting it leaves the
    /// ungoverned path untouched and fails every governed upload closed.
    pub fn with_gate(mut self, context: GateContext) -> Self {
        self.gate_context = Some(context);
        self
    }

    /// The bucket whose rules allowed this upload. It opens in no other one of the same name.
    pub fn in_bucket(mut self, bucket: Option<BucketIdentity>) -> Self {
        self.opened_in = bucket;
        self
    }

    fn call(&mut self, state: CreateMultipartState, call: IoCall) -> Turn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn unexpected(&self, expected: &'static str, event: Event) -> CreateMultipartError {
        let received = event.label();
        if let Ok(BlobEvent::Error(error)) = event.into_blob() {
            return error.into();
        }
        CreateMultipartError::InvalidStateEvent {
            state: self.state.clone(),
            expected,
            received,
        }
    }

    fn resolved(&self) -> Result<ResolvedBackend, CreateMultipartError> {
        self.resolved
            .clone()
            .ok_or(CreateMultipartError::CreateUploadFailed)
    }

    /// A fenced destination opens no provider upload; the transaction checks the fence again.
    fn check_open_fence(&mut self) -> Turn {
        if let Some(binding) = self.binding.as_ref() {
            let reads = authority_reads(binding.set_id);
            return self.call(
                CreateMultipartState::ReadRecord,
                outside(IoCall::Read(reads)),
            );
        }
        self.read_open_fence()
    }

    fn record_checked(&mut self, values: Vec<Option<Value>>) -> Turn {
        let binding = self.binding.as_ref();
        let binding = binding.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let [record, fence] =
            <[_; 2]>::try_from(values).map_err(|_| CreateMultipartError::CreateUploadFailed)?;
        let key = &self.input.key;
        let authority = write_authority(binding, key, record.as_deref(), fence.as_deref())?;
        self.authority = Some(authority);
        self.read_open_fence()
    }

    fn read_open_fence(&mut self) -> Turn {
        let read = read_row(PURGE_FENCE_KEYSPACE, fence_key(&self.input.bucket));
        self.call(CreateMultipartState::CheckOpenFence, outside(read))
    }

    /// S3 backends open the provider upload the parts stream into; others answer `None`.
    fn open_upload(&mut self, fence: Option<Value>) -> Turn {
        check_fence_row(fence.as_deref(), &self.input.bucket, &self.input.key)?;
        // Encrypted parts are sealed pieces of their own; completion composes them.
        if let Some(encryption) = self.encryption {
            let reads = abe_reads(encryption.plan.key);
            return self.call(CreateMultipartState::ReadAbe, outside(IoCall::Read(reads)));
        }
        let resolved = self.resolved()?;
        // Under an import rule the provider upload ends at the plain path its version id names.
        let id = self.ids.mint(self.now_ms);
        let (bucket, key) = (&self.input.bucket, &self.input.key);
        let mut places = self.input.routing.plain_targets(bucket, key, id);
        places.retain(|place| place.backend == resolved.backend);
        let Some(target) = places.first() else {
            if self.input.routing.mapped(bucket) {
                return Err(CreateMultipartError::Unmapped);
            }
            return self.open_native(None);
        };
        // A folder object holds no bytes, so no upload can compose one.
        if key.ends_with('/') {
            return Err(CreateMultipartError::Unmapped);
        }
        let plain = PlainPath {
            path: target.path.clone(),
            ulid: id,
            version_id: id,
            if_not_exists: false,
            exact: false,
        };
        if !target.same_name {
            return self.open_native(Some(plain));
        }
        // A same-name upload picks its path as a single write does; completion checks it again.
        self.plain = Some(plain);
        match places_call(&places) {
            Some(read) => {
                self.places = places;
                self.call(CreateMultipartState::ReadPlainOwner, outside(read))
            }
            None => {
                // As at completion, only a record proves the path the upload's own.
                self.plain_owned = false;
                self.stat_plain()
            }
        }
    }

    fn plain_owner(&mut self, values: Vec<Option<Value>>) -> Turn {
        let places = std::mem::take(&mut self.places);
        let placed = pick_place(&places, &values, &self.input.key)?;
        let placed = placed.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let plain = self.plain.as_mut();
        let plain = plain.ok_or(CreateMultipartError::CreateUploadFailed)?;
        plain.path = placed.target.path;
        self.plain_owned = placed.owned;
        self.stat_plain()
    }

    fn stat_plain(&mut self) -> Turn {
        let plain = self.plain.as_ref();
        let path = plain
            .ok_or(CreateMultipartError::CreateUploadFailed)?
            .path
            .clone();
        let stat = BlobEffect::StatPlain {
            backend: self.resolved()?.backend,
            path,
        };
        self.call(CreateMultipartState::StatPlain, Effect::blob(stat).into())
    }

    fn plain_stat(&mut self, event: Event) -> Turn {
        let plain = self.plain.take();
        let plain = plain.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let (exists, version) = match event.into_blob() {
            Ok(BlobEvent::PlainStat { exists, version }) => (exists, version),
            Ok(blob) => {
                return Err(self.unexpected("Event::Blob(BlobEvent::PlainStat)", Event::blob(blob)));
            }
            Err(event) => return Err(self.unexpected("Event::Blob(BlobEvent::PlainStat)", event)),
        };
        let replaces = version.is_some() && self.plain_owned;
        let (path, if_not_exists) = same_name_path(&plain.path, plain.ulid, exists, replaces);
        self.open_native(Some(PlainPath {
            path,
            if_not_exists,
            ..plain
        }))
    }

    /// Backends without a provider upload answer `None`; their parts are composed instead.
    fn open_native(&mut self, plain: Option<PlainPath>) -> Turn {
        let open = BlobEffect::OpenUpload {
            record_id: self.upload_id,
            bucket: self.input.bucket.clone(),
            key: self.input.key.clone(),
            resolved: self.resolved()?,
            created_by: self.input.created_by,
            plain,
        };
        self.call(CreateMultipartState::OpenUpload, Effect::blob(open).into())
    }

    fn upload_opened(&mut self, event: Event) -> Turn {
        let backend_upload = match event.into_blob() {
            Ok(BlobEvent::UploadOpened { backend_upload }) => backend_upload,
            Ok(blob) => {
                return Err(
                    self.unexpected("Event::Blob(BlobEvent::UploadOpened)", Event::blob(blob))
                );
            }
            Err(event) => {
                return Err(self.unexpected("Event::Blob(BlobEvent::UploadOpened)", event));
            }
        };
        self.backend_upload = backend_upload;
        self.check_purge_fence()
    }

    /// Creates the object key and envelope now, so completion needs no private key.
    fn abe_read(&mut self, values: Vec<(Key, Option<Value>)>) -> Turn {
        let plan = self.encryption.map(|encryption| encryption.plan);
        let plan = plan.ok_or(CreateMultipartError::CreateUploadFailed)?;
        // A generation without admitted parameters keeps bucket-only pieces.
        if (values.first()).is_some_and(|(_, parameters)| parameters.is_none()) {
            return self.check_purge_fence();
        }
        let (parameters, epoch) = parse_abe(&values, plan.key).map_err(BlobError::from)?;
        let envelope = AbeEffect::Envelope(EnvelopePlan {
            parameters,
            epoch,
            write_id: self.ids.mint(self.now_ms),
            object_key: self.input.key.clone(),
            bucket_public: plan.public_key,
        });
        let create = Effect::blob(BlobEffect::Abe(Box::new(envelope)));
        self.call(CreateMultipartState::CreateEnvelope, create.into())
    }

    fn envelope_created(&mut self, event: Event) -> Turn {
        let abe = match event.into_blob() {
            Ok(BlobEvent::Abe(abe)) => abe,
            Ok(blob) => {
                return Err(self.unexpected("Event::Blob(BlobEvent::Abe)", Event::blob(blob)));
            }
            Err(event) => return Err(self.unexpected("Event::Blob(BlobEvent::Abe)", event)),
        };
        let AbeEvent::Envelope(envelope) = *abe else {
            return Err(CreateMultipartError::CreateUploadFailed);
        };
        self.envelope = Some(envelope);
        self.check_purge_fence()
    }

    /// Reads the bucket and its encryption settings; an encrypted bucket also needs its key.
    fn handle_gate_bucket(&mut self, values: Vec<Option<Value>>) -> Turn {
        let [bucket, settings] =
            <[_; 2]>::try_from(values).map_err(|_| CreateMultipartError::CreateUploadFailed)?;
        let bucket = bucket
            .as_ref()
            .map(|value| BucketInfo::from_bytes(value.as_ref()))
            .transpose()?;
        let settings = BucketEncryption::from_row(settings.as_deref())?;
        let Some(key) = settings.active_key() else {
            return self.gate_bucket(bucket);
        };
        self.settings = Some((bucket, settings));
        let read = read_row(BUCKET_KEY_KEYSPACE, key.key());
        self.call(CreateMultipartState::ReadBucketKey, outside(read))
    }

    /// Captures the seal plan from the active key record, then gates the bucket.
    fn handle_bucket_key(&mut self, value: Option<Value>) -> Turn {
        let settings = self.settings.take();
        let (bucket, settings) = settings.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let value = value.ok_or(BucketKeyError::Unsupported)?;
        let plan = BucketKeyRecord::from_bytes(value.as_ref())
            .map_err(CreateMultipartError::from)
            .and_then(|record| Ok(SealPlan::capture(&settings, &record)?));
        if let Some(algorithm) = self.input.checksum_hint.as_ref().and_then(full_digest) {
            return Err(CreateMultipartError::UnsupportedChecksum(
                algorithm.s3_name(),
            ));
        }
        let plan = plan?.ok_or(BucketKeyError::Unsupported)?;
        let compression = bucket.as_ref().map(|bucket| bucket.compression);
        self.encryption = Some(UploadEncryption {
            plan,
            compression: compression.unwrap_or_default(),
        });
        self.gate_bucket(bucket)
    }

    fn gate_bucket(&mut self, bucket: Option<BucketInfo>) -> Turn {
        self.stored_policies = GatedBucket::observe(bucket.as_ref()).policies;
        let found = bucket.as_ref().map(BucketInfo::identity);
        if self
            .opened_in
            .as_ref()
            .is_some_and(|allowed| found.as_ref() != Some(allowed))
        {
            return Err(PolicyGateError::Drift.into());
        }
        self.opened_in = found;
        self.binding = bucket
            .as_ref()
            .and_then(|bucket| bucket.distribution.clone());
        self.inventory = self.binding.as_ref().map(|binding| {
            let mut change = InventoryChange::new(binding.set_id, self.input.key.clone());
            change.upload = Some((self.upload_id, true));
            InventoryUpdate::new(change)
        });
        let compression = bucket.as_ref().map(|bucket| bucket.compression);
        self.resolved = self
            .resolved
            .take()
            .map(|resolved| resolved.with_compression(compression.unwrap_or_default()));
        let group_id = bucket
            .as_ref()
            .map_or(self.input.group_id, |bucket| bucket.group_id);
        let gate = write_gate(
            self.gate_context.as_ref(),
            &self.stored_policies,
            Some(group_id),
        )?;
        match gate {
            None => self.check_open_fence(),
            Some(gate) => self.call(CreateMultipartState::PolicyGate, IoCall::child(gate)),
        }
    }

    fn finish_gate(&mut self, result: IoResult) -> Turn {
        let outcome = result.child::<PolicyGateOutcome, ReadPolicyError>()?;
        gate_decision(outcome.map_err(PolicyGateError::from)?)?;
        self.stored_subject = self
            .gate_context
            .as_ref()
            .map_or(0, |context| context.subject.generation);
        self.check_open_fence()
    }

    /// The first read of the transaction, which opens it.
    fn check_purge_fence(&mut self) -> Turn {
        let read = read_row(PURGE_FENCE_KEYSPACE, fence_key(&self.input.bucket));
        self.call(CreateMultipartState::CheckPurgeFence, read)
    }

    fn fence_checked(&mut self, fence: Option<Value>) -> Turn {
        check_fence_row(fence.as_deref(), &self.input.bucket, &self.input.key)?;
        let Some(authority) = self.authority.as_ref() else {
            return self.fence_backend();
        };
        // A fence, transfer or replaced bucket since the first check conflicts the commit.
        let bucket = (S3_BUCKET_KEYSPACE, self.input.bucket.as_bytes().into());
        let mut reads = vec![bucket];
        reads.extend(authority_reads(authority.binding.set_id));
        self.call(CreateMultipartState::CheckAuthority, IoCall::Read(reads))
    }

    fn authority_checked(&mut self, values: Vec<Option<Value>>) -> Turn {
        let authority = self.authority.as_ref();
        let authority = authority.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let mut values = values.into_iter();
        let (bucket, record, fence) = (
            values.next().flatten(),
            values.next().flatten(),
            values.next().flatten(),
        );
        let bound = (bucket.as_deref())
            .and_then(|value| BucketInfo::from_bytes(value).ok())
            .and_then(|info| info.distribution)
            .is_some_and(|bound| {
                let wanted = &authority.binding;
                (bound.set_id, bound.member_id, bound.incarnation)
                    == (wanted.set_id, wanted.member_id, wanted.incarnation)
            });
        if !bound {
            return Err(GuardError::Unbound(authority.binding.set_id).into());
        }
        let key = &self.input.key;
        check_authority(authority, key, record.as_deref(), fence.as_deref())?;
        self.fence_backend()
    }

    /// A group backend must still exist and be enabled when the record commits.
    fn fence_backend(&mut self) -> Turn {
        let BackendRef::Group(backend_id) = self.resolved()?.backend else {
            return self.check_settings();
        };
        let read = read_row(STORAGE_BACKEND_KEYSPACE, backend_key(backend_id));
        self.call(CreateMultipartState::FenceBackend, read)
    }

    fn backend_fenced(&mut self, value: Option<Value>) -> Turn {
        let record = value
            .map(|value| GroupStorage::from_bytes(&value))
            .transpose()?;
        if !record.is_some_and(|record| !record.disabled) {
            return Err(BackendFenceError::Unavailable.into());
        }
        self.check_settings()
    }

    /// Rereads the bucket and its settings in the transaction, so a deletion, mode change or
    /// rotation that started meanwhile conflicts instead of leaving a stale upload.
    fn check_settings(&mut self) -> Turn {
        let key: Key = self.input.bucket.as_bytes().to_vec().into();
        let reads = vec![
            (BUCKET_ENCRYPTION_KEYSPACE, key.clone()),
            (S3_BUCKET_KEYSPACE, key),
        ];
        self.call(CreateMultipartState::CheckSettings, IoCall::Read(reads))
    }

    fn settings_checked(&mut self, values: Vec<Option<Value>>) -> Turn {
        let [settings, bucket] =
            <[_; 2]>::try_from(values).map_err(|_| CreateMultipartError::CreateUploadFailed)?;
        let bucket = (bucket.as_deref())
            .map(BucketInfo::from_bytes)
            .transpose()?;
        if bucket.as_ref().map(BucketInfo::identity) != self.opened_in {
            return Err(PolicyGateError::Drift.into());
        }
        let plan = self.encryption.map(|encryption| encryption.plan);
        let settings = BucketEncryption::from_row(settings.as_deref())?;
        storage_current(plan.as_ref(), &settings)?;
        self.write_upload()
    }

    fn write_upload(&mut self) -> Turn {
        let resolved = self.resolved.take();
        let resolved = resolved.ok_or(CreateMultipartError::CreateUploadFailed)?;
        let record = MultipartUpload {
            backend: resolved.backend,
            storage_class: resolved.storage_class,
            upload_id: self.upload_id,
            bucket: self.input.bucket.clone(),
            key: self.input.key.clone(),
            group_id: self.input.group_id,
            created_by: self.input.created_by,
            created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms),
            status: MultipartUploadStatus::Open,
            checksum_hint: self.input.checksum_hint.clone(),
            metadata: self.metadata.clone(),
            placement_policies: self.stored_policies.clone(),
            subject_generation: self.stored_subject,
            completing_since_ms: None,
            backend_upload: self.backend_upload.clone(),
            encryption: self.encryption,
        };
        let row = (
            UPLOAD_KEYSPACE,
            record.upload_id.to_bytes().to_vec().into(),
            record.to_bytes()?.into(),
        );
        self.record = Some(record);
        self.call(CreateMultipartState::WriteUpload, IoCall::Write(vec![row]))
    }

    /// The bucket counts the upload in the transaction that creates its record.
    fn record_written(&mut self) -> Turn {
        let count = upload_count(&self.input.bucket, 1);
        self.call(CreateMultipartState::CountUpload, count)
    }

    fn upload_counted(&mut self) -> Turn {
        let call = self
            .inventory
            .as_mut()
            .and_then(InventoryUpdate::start_calls);
        match call {
            Some(call) => self.call(CreateMultipartState::CountInventory, call.into_call()),
            None => self.write_pending(),
        }
    }

    fn inventory_counted(&mut self, result: IoResult) -> Turn {
        let inventory = self.inventory.as_mut();
        let inventory = inventory.ok_or(CreateMultipartError::CreateUploadFailed)?;
        match inventory.step_calls(result)? {
            Some(call) => Ok(Next::Call(call.into_call())),
            None => self.write_pending(),
        }
    }

    /// Writes the pending envelope, if any, then commits.
    fn write_pending(&mut self) -> Turn {
        if let Some(envelope) = self.envelope.take() {
            let value = envelope.to_bytes().map_err(BlobError::from)?;
            let row = (
                ABE_PENDING_KEYSPACE,
                self.upload_id.to_bytes().to_vec().into(),
                value.into(),
            );
            return self.call(CreateMultipartState::WritePending, IoCall::Write(vec![row]));
        }
        self.created()
    }

    /// The committed record owns the provider upload from here on.
    fn created(&mut self) -> Turn {
        let record = self.record.clone();
        let record = record.ok_or(CreateMultipartError::CreateUploadFailed)?;
        self.committing = true;
        Ok(Next::Done(CreateMultipartResult { record }))
    }
}

/// A plain upload needs a bucket that still stores plain bytes; a sealed one its exact plan.
pub fn storage_current(
    plan: Option<&SealPlan>,
    settings: &BucketEncryption,
) -> Result<(), BucketKeyError> {
    match plan {
        Some(plan) => plan.still_current(settings),
        None if settings.is_encrypted() => Err(BucketKeyError::StaleGeneration {
            requested: 0,
            current: settings.key_generation,
        }),
        None => Ok(()),
    }
}

/// A read before the transaction, which the upload record's transaction checks again.
fn outside(call: IoCall) -> IoCall {
    StagedCall::Outside(call).into_call()
}

/// Sealed parts are combined without their plaintext, so only CRCs give a full-object checksum.
fn full_digest(hint: &MultipartChecksumHint) -> Option<ChecksumAlgorithm> {
    let algorithm = hint.algorithm?;
    let crc = matches!(
        algorithm,
        ChecksumAlgorithm::Crc32 | ChecksumAlgorithm::Crc32c | ChecksumAlgorithm::Crc64Nvme
    );
    (hint.checksum_type == MultipartChecksumType::FullObject && !crc).then_some(algorithm)
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod pure_tests;
