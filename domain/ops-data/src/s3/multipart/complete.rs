//! Completes a multipart upload by composing its parts into one blob version and committing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::distribution::guard::{GuardError, WriteAuthority, authority_reads, record_completion};
use crate::distribution::inventory::InventoryUpdate;
use crate::s3::multipart::create::storage_current;
use crate::s3::multipart::target::{StatusCheck, UploadTargetError, validate_upload};
use crate::s3::object::put::abe::{abe_reads, keyed, parse_abe};
use crate::s3::purge_fence::{PurgeFenceError, check_fence_row, fence_key};
use crate::s3::row_fence::RowFence;
use crate::s3::usage::{
    QuotaGate, QuotaGateError, UsageCounterUpdate, UsageUpdateError, schedule_snapshot_publish,
};
use crate::s3::write_cleanup::{RollbackWrite, WriteCleanup};
use aruna_core::backoff::conflict_backoff;
use aruna_core::blob_records::HeadAliasContext;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ABE_PENDING_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BUCKET_ENCRYPTION_KEYSPACE, PURGE_FENCE_KEYSPACE, RECEIPT_EXPIRY_KEYSPACE, S3_BUCKET_KEYSPACE,
    UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE, UPLOAD_RECEIPT_KEYSPACE,
};
use aruna_core::managed_copy::ManagedCopyError;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::query::ResultFence;
use aruna_core::rows::read_row;
use aruna_core::structs::checksum::{ChecksumAlgorithm, ExpectedChecksum, HASH_MD5};
use aruna_core::structs::checksum::{Hasher, combine_crcs};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::PathRestriction;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::{PlacementPolicyError, PlacementPolicyRef};
use aruna_core::structs::storage::abe::{AbeError, ObjectEnvelope};
use aruna_core::structs::storage::backend_import::{ObjectIfMatch, PlainPath};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobCleanupWork, BucketInfo, CurrentVersionPointer,
    ResolvedBackend, WriteOwner,
};
use aruna_core::structs::storage::cleanup::schedule_cleanup_effect;
use aruna_core::structs::storage::distribution::hint::SetHint;
use aruna_core::structs::storage::distribution::{DistributionBinding, OriginalEpoch};
use aruna_core::structs::storage::encryption::{BucketEncryption, BucketKeyError, SealPlan};
use aruna_core::structs::storage::format::{Compression, EncodingClass};
use aruna_core::structs::storage::multipart::{
    MultipartChecksumType, MultipartPart, MultipartPartKey, MultipartUpload, MultipartUploadStatus,
    RECEIPT_TTL_MS, UploadReceipt, UploadReceiptKey, WorkingShare, receipt_expiry_key,
};
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::structs::storage::routing::{PlainTarget, RoutingSnapshot};
use aruna_core::structs::storage::table_bucket::TableWrite;
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::backends::BackendFenceError;
use aruna_ops_identity::placement::policy::gate::{
    GateContext, GatedBucket, PolicyGateError, PolicyGateOutcome, gate_decision, union_refs,
    write_gate,
};
use aruna_ops_identity::placement::policy::read::ReadPolicyError;
use std::collections::HashMap;
use std::time::SystemTime;

use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

#[path = "dedup.rs"]
mod dedup;
#[path = "finalize.rs"]
mod finalize;
#[path = "plain.rs"]
mod plain;

/// Part rows read per page.
const PART_PAGE: usize = 256;

/// Bounded retries for a conflict on the finalize commit: completions in one group contend on
/// shared counters, which is a refused transaction, not a failed request.
const CONFLICT_RETRIES: u8 = 8;

#[derive(Debug, Eq, PartialEq)]
pub enum CompleteUploadState {
    Init,
    /// Reads the receipt of an earlier create-only completion of this upload.
    ReadReceipt,
    /// Marks the upload completing in its own transaction.
    MarkUpload,
    /// Reads the key's head before touching tenant storage for a conditional completion.
    CheckCreateHead,
    /// Reads the head version before touching tenant storage for a conditional completion.
    CheckCreateLiveness,
    /// Reads the head version's location to check `If-Match` before touching tenant storage.
    CheckCreateLocation,
    /// Reads which key the rule recorded at the path of a same-name object.
    ReadPlainOwner,
    /// Looks at the path of a same-name object before it is composed.
    StatPlain,
    ReserveCompose,
    ReadUploadParts,
    ReadGateBucket,
    /// Reads a distributed bucket's record: only the key's coordinator completes, at its epoch.
    ReadRecord,
    PolicyGate,
    ComposeBlob,
    /// Records what a plain object will be before its bytes reach the path.
    WriteIntent,
    /// Syncs that record to disk before the compose.
    SyncIntent,
    /// Deletes the record of a compose the provider refused before any byte moved.
    DropIntent,
    /// Syncs that delete to disk.
    SyncDroppedIntent,
    /// Records the hash of the composed bytes in the write intent.
    WriteEvidence,
    /// Marks the intents of a refused create-only completion refused.
    MarkRefusedIntent,
    /// Syncs that mark to disk before the refusal answers.
    SyncRefusedIntent,
    /// Reads the location row of the composed content before the finalize transaction.
    ReadStoredCopy,
    /// Asks the backend whether the copy that row names is still there.
    StatStoredCopy,
    /// Publishes the composed object in the finalize transaction, run as a child.
    Finalize,
    /// Waits out a lost finalize conflict before the next finalize.
    FinalizeBackoff,
    CheckPurgeFinalize,
    ReadBucketDefault,
    CheckSealSettings,
    FenceAbe,
    FenceBackend,
    CheckHashLookup,
    /// Reads the current version and its file, which a re-upload of the same bytes reads too.
    ReadDedupHead,
    ReadDedupVersion,
    ReadDedupLocation,
    ReadDedupProvider,
    ReadDedupClaim,
    WriteBlobLocation,
    ReadObjectLookup,
    ReadLivenessVersion,
    ReadLivenessLocation,
    WriteBlobHead,
    DeleteWatch,
    WritePathIndex,
    WriteVersionRecord,
    WriteEnvelope,
    WriteCopyOwner,
    RegisterManagedCopy,
    WriteObjectMetadata,
    /// Reads the record in the finalize transaction, so only the delete that finds it counts.
    ReadUploadRecord,
    CountUpload,
    DeleteUploadRecords,
    /// Reads the import rule a plain object's import row belongs to.
    ReadImportRule,
    /// Reads which rules read the composed path, inside the finalize transaction.
    ReadReaders,
    /// Deletes the intent record in the version transaction.
    RetireIntent,
    /// Reads the version an import may have registered already.
    ReadRegistered,
    /// Reads the delete trail of an upload no import registered, before its head moves.
    ReadTrail,
    /// Drops the location the upload staged for bytes an import registered already.
    DropStagedLocation,
    WriteCleanupRecords,
    WriteReplicationObligation,
    EnforceQuota,
    UpdateUsage,
    /// Closes the upload in the inventory of a distributed bucket before a registered commit.
    CloseInventory,
    /// Records the receipt of a create-only completion with its publication.
    WriteReceipt,
    /// Reads the caller's fence rows, or writes their receipts, in the finalize transaction.
    RowFence,
    /// The finalize failed; only the cleanup in `abort` remains.
    Error,
}

#[derive(Debug, Error, PartialEq)]
pub enum CompleteUploadError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error("{}", aruna_core::structs::storage::routing::UNMAPPED_KEY)]
    Unmapped,
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    Distribution(#[from] GuardError),
    #[error(transparent)]
    BlobError(#[from] BlobError),
    #[error(transparent)]
    BackendFenceError(#[from] BackendFenceError),
    #[error("Invalid operation state")]
    InvalidOperationState,
    #[error("stored part does not live on the upload's pinned backend")]
    BackendMismatch,
    #[error("The specified upload does not exist.")]
    NoSuchUpload,
    #[error("The specified multipart upload does not match the target object.")]
    UploadTargetMismatch,
    #[error("The multipart upload is no longer open.")]
    UploadNotOpen,
    #[error("The upload is being completed, retry shortly.")]
    CompletionInProgress,
    #[error("The requested multipart upload contains no parts.")]
    MissingParts,
    #[error("The specified multipart upload has missing part data.")]
    InvalidPart,
    #[error("The list of parts was not in ascending order.")]
    InvalidPartOrder,
    #[error("The provided multipart object size did not match the uploaded parts.")]
    InvalidObjectSize,
    #[error("Your proposed upload is smaller than the minimum allowed object size.")]
    EntityTooSmall,
    #[error("missing stored checksum for {0}")]
    MissingExpectedChecksum(&'static str),
    #[error("checksum mismatch for {0}")]
    ChecksumMismatch(&'static str),
    #[error("multipart completion checksum contract does not match the initiation request")]
    ChecksumContractMismatch,
    #[error("missing MD5 hash for part etag validation")]
    MissingPartEtag,
    #[error("part etag mismatch")]
    PartEtagMismatch,
    #[error(transparent)]
    UsageUpdateError(#[from] UsageUpdateError),
    #[error(transparent)]
    QuotaGateError(#[from] QuotaGateError),
    #[error(transparent)]
    ManagedCopyError(#[from] ManagedCopyError),
    #[error(transparent)]
    PolicyGate(#[from] PolicyGateError),
    #[error(transparent)]
    PolicyError(#[from] PlacementPolicyError),
    #[error(transparent)]
    PurgeFence(#[from] PurgeFenceError),
    #[error("group storage quota exceeded: {usage} bytes would exceed limit of {limit} bytes")]
    QuotaExceeded { limit: u64, usage: u64 },
    #[error("CompleteMultipartUpload failed")]
    CompleteUploadFailed,
    #[error("the version already exists with other content")]
    VersionExists,
    #[error("the version was deleted on purpose")]
    HistoryDeleted,
    #[error("the import rule of the folder was removed")]
    ImportRemoved,
    #[error(transparent)]
    BucketKey(#[from] BucketKeyError),
    #[error("usage counters are being rebuilt; retry later")]
    UsageRebuilding,
    #[error("an object exists at this key")]
    ObjectExists,
    #[error("the destination ETag did not match")]
    PreconditionFailed,
    #[error("the upload was completed with other parts")]
    ReceiptMismatch,
    #[error("the key's head changed since it was expected")]
    HeadChanged,
    #[error("a fence row no longer reads as given")]
    FenceTaken,
}

impl From<UploadTargetError> for CompleteUploadError {
    fn from(error: UploadTargetError) -> Self {
        match error {
            UploadTargetError::TargetMismatch => Self::UploadTargetMismatch,
            UploadTargetError::NotOpen => Self::UploadNotOpen,
            UploadTargetError::CompletionInProgress => Self::CompletionInProgress,
        }
    }
}

/// A refused call fails as its storage error; a lost conflict as the transaction conflict.
impl From<IoError> for CompleteUploadError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type Turn = Result<Next<CompleteUploadResult>, CompleteUploadError>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompleteMultipartPart {
    pub part_number: u16,
    pub etag: Option<String>,
    pub expected_checksums: Vec<ExpectedChecksum>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompleteUploadInput {
    pub bucket: String,
    pub key: String,
    pub upload_id: Ulid,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub completed_parts: Vec<CompleteMultipartPart>,
    pub expected_checksums: Vec<ExpectedChecksum>,
    pub checksum_algorithm: Option<ChecksumAlgorithm>,
    pub checksum_type: MultipartChecksumType,
    pub checksum_type_explicit: bool,
    pub object_size: Option<u64>,
    pub created_by: UserId,
    /// Hard ceiling (bytes) the group's realm-wide `logical_bytes` may reach,
    /// resolved from the realm quota config at the request surface. `None` =
    /// unlimited, so no gate is enforced.
    pub quota_ceiling: Option<u64>,
    /// Wall clock (epoch ms) the completion lease is stamped and judged against.
    pub now_ms: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompleteUploadResult {
    pub location: BackendLocation,
    pub version_id: Ulid,
    pub checksum_type: MultipartChecksumType,
    pub response_hashes: HashMap<String, Vec<u8>>,
    pub part_count: usize,
}

/// Runs outside any transaction: the mark, the finalize and the reopen of the record each
/// commit as their own child. The finalize runs as a second instance of this operation with
/// `finalizing` set, in one write transaction.
#[derive(Debug, PartialEq)]
pub struct CompleteUploadOperation {
    now_ms: u64,
    ids: IdMint,
    state: CompleteUploadState,
    input: CompleteUploadInput,
    /// This instance is the finalize child.
    finalizing: bool,
    /// The digest of the request as sent, before the upload record fills its defaults.
    digest: Option<[u8; 32]>,
    upload_record: Option<MultipartUpload>,
    /// The mark may have committed, so a failure reopens the record.
    marked: bool,
    upload_parts: Vec<MultipartPart>,
    resolved_parts: Vec<MultipartPart>,
    composed_location: Option<BackendLocation>,
    /// The composed object after a commit whose outcome is unknown. Held apart
    /// from `composed_location` so `abort` cannot delete bytes a commit owns.
    reconcile_location: Option<BackendLocation>,
    /// A pre-finalize write has no committed owner, even when its hash is absent.
    delete_location: Option<BackendLocation>,
    /// The composed object a refused finalize deletes.
    rollback: Option<BackendLocation>,
    cleanup: WriteCleanup<CompleteUploadError>,
    final_location: Option<BackendLocation>,
    composite_hashes: HashMap<String, Vec<u8>>,
    version_id: Option<Ulid>,
    version_created_at: Option<SystemTime>,
    existing_pointer: Option<CurrentVersionPointer>,
    new_blob: bool,
    /// The stored copy of the composed content the backend confirmed before the finalize.
    stored_copy: Option<BackendLocation>,
    /// The location row named a copy nobody confirmed, so it is rewritten to the composed object.
    replaced: bool,
    was_live: bool,
    /// Offered directory bytes the replaced head stops charging.
    released_bytes: u64,
    usage_update: Option<UsageCounterUpdate>,
    quota_gate: Option<QuotaGate>,
    rocrate_limits: RoCrateLimits,
    restrictions: Option<Vec<PathRestriction>>,
    /// Refs stored on the version record, reused verbatim by its registration.
    stored_policies: Vec<PlacementPolicyRef>,
    /// Destination default, read inside the finalize transaction.
    bucket_policies: Vec<PlacementPolicyRef>,
    /// Destination details of this node. Absent means no governed object may be
    /// composed or registered here.
    gate_context: Option<GateContext>,
    /// What the gate decided on, re-read inside the finalize transaction.
    gated_bucket: Option<GatedBucket>,
    /// The bucket's compression when the gate read it; the composed object uses it.
    compression: Compression,
    /// The set hint of a distributed bucket; ordinary buckets mint plain ULIDs.
    set_hint: Option<SetHint>,
    /// The bucket's distribution binding, whose inventory the finalize transaction maintains.
    binding: Option<DistributionBinding>,
    /// The head the finalize installs and the epoch of its version, for the inventory.
    head_pointer: Option<CurrentVersionPointer>,
    version_epoch: OriginalEpoch,
    /// The coordinator authority the completion was routed under; finalize rechecks it.
    authority: Option<WriteAuthority>,
    /// The close-only inventory update of a completion that adopts a registered version.
    close: Option<InventoryUpdate>,
    /// The reopen of the record is already planned or done.
    reset_done: bool,
    /// Finalize runs that lost a transaction conflict.
    conflicts: u8,
    /// Working set of a sealed composition, reserved before a piece record is kept. It stays
    /// until the operation drops the selected piece records.
    compose_share: Option<WorkingShare>,
    /// Selected parts with their piece records, gathered while the part rows are paged.
    selected_parts: HashMap<u16, MultipartPart>,
    selected_bytes: u64,
    /// The pending envelope that passed the fence, published with the version.
    envelope: Option<ObjectEnvelope>,
    envelope_bytes: u64,
    /// A stale encrypted upload loses its pending envelope when its record is reopened.
    reclaim_pending: bool,
    /// A refused publication rechecks its pending envelope in the reopen.
    recheck_pending: bool,
    routing: Option<RoutingSnapshot>,
    plain: Option<PlainTarget>,
    /// The provider buckets that may hold the key, until their records pick the plain target.
    plain_places: Vec<PlainTarget>,
    /// The path a same-name object looks at, and whether the file there may be replaced.
    plain_stat_at: Option<(BackendRef, String)>,
    plain_owned: bool,
    /// The size of the file the rule recorded at the path, for any key.
    plain_recorded: Option<u64>,
    /// What the provider bucket counted before this object, if it has limits.
    plain_counts: Option<BucketCounters>,
    /// The path composed last and the backend version the compose reported.
    plain_path: Option<PlainPath>,
    plain_version: Option<String>,
    plain_etag: Option<String>,
    /// The compose that waits for its intent record.
    pending_compose: Option<IoCall>,
    /// An import registered this version with the same bytes before the finalize.
    registered: bool,
    /// The assembled linked file the version gives up for the current version's identical one.
    dedup: Option<BackendLocation>,
    dedup_checked: bool,
    /// The delete trail read for a listed upload's version before its head moves.
    trail_scan: Option<crate::s3::object::put::trail::TrailScan>,
    /// The intent record of the compose in flight.
    written_intent: Vec<Key>,
    /// The rules that read the composed path, as the finalize transaction reads them.
    readers: crate::s3::object::put::sharing::ReaderScan,
    version_origin: Option<VersionOrigin>,
    watch_present: bool,
    rolled_back: bool,
    /// Refuses to replace a live object (`If-None-Match: *`).
    create_only: bool,
    if_match: Option<ObjectIfMatch>,
    refusal: Option<CompleteUploadError>,
    /// Commits a receipt with the publication and replays it for a retry.
    receipt: bool,
    /// The head the caller saw, `None` for no head; another head refuses the completion.
    expected_head: Option<Option<Ulid>>,
    row_fence: Option<RowFence>,
    /// The class a completion in a table bucket was admitted as; any other is refused there.
    table: Option<TableWrite>,
}

impl Operation for CompleteUploadOperation {
    type Output = CompleteUploadResult;
    type Error = CompleteUploadError;

    fn first(&mut self) -> Turn {
        match (self.finalizing, self.receipt) {
            (true, _) => self.read_publication(),
            (false, true) => self.read_receipt(),
            (false, false) => self.mark_upload(),
        }
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            CompleteUploadState::Init => self.first(),
            CompleteUploadState::ReadReceipt => self.receipt_read(result.value()?),
            CompleteUploadState::MarkUpload => self.upload_marked(result),
            CompleteUploadState::CheckCreateHead => self.create_head_read(result.value()?),
            CompleteUploadState::CheckCreateLiveness => self.create_liveness_read(result.value()?),
            CompleteUploadState::CheckCreateLocation => self.create_location_read(result.value()?),
            CompleteUploadState::ReadPlainOwner => self.plain_owner(result.values()?),
            CompleteUploadState::StatPlain => self.plain_stat(result.event()?),
            CompleteUploadState::ReserveCompose => self.compose_reserved(result.event()?),
            CompleteUploadState::ReadUploadParts => self.upload_parts_read(result),
            CompleteUploadState::ReadGateBucket => self.handle_gate_bucket(result.value()?),
            CompleteUploadState::ReadRecord => self.record_checked(result.values()?),
            CompleteUploadState::PolicyGate => self.gate_passed(result),
            CompleteUploadState::ComposeBlob => self.handle_blob_composed(result.event()?),
            CompleteUploadState::WriteIntent => self.intent_written(result),
            CompleteUploadState::SyncIntent => self.intent_synced(result),
            CompleteUploadState::DropIntent => self.intent_dropped(result),
            CompleteUploadState::SyncDroppedIntent => self.dropped_synced(result),
            CompleteUploadState::WriteEvidence => self.evidence_written(result),
            CompleteUploadState::ReadStoredCopy => self.stored_copy_read(result.value()?),
            CompleteUploadState::StatStoredCopy => self.stored_copy_stat(result.event()?),
            CompleteUploadState::MarkRefusedIntent => self.refused_intent_written(result),
            CompleteUploadState::SyncRefusedIntent => {
                result.done()?;
                self.state = CompleteUploadState::Error;
                Err(self
                    .refusal
                    .take()
                    .unwrap_or(CompleteUploadError::InvalidOperationState))
            }
            CompleteUploadState::Finalize => self.finalized(result),
            CompleteUploadState::FinalizeBackoff => match result {
                IoResult::Woke => self.read_stored_copy(),
                other => Err(IoError::Unexpected {
                    expected: "IoResult::Woke",
                    got: other.label(),
                }
                .into()),
            },
            CompleteUploadState::CheckPurgeFinalize => self.publication_checked(result.values()?),
            CompleteUploadState::ReadBucketDefault => self.handle_default_read(result.values()?),
            CompleteUploadState::CheckSealSettings => self.seal_settings_read(result.value()?),
            CompleteUploadState::FenceAbe => self.abe_fenced(result.values()?),
            CompleteUploadState::FenceBackend => self.backend_fenced(result.value()?),
            CompleteUploadState::CheckHashLookup => self.hash_checked(result.value()?),
            CompleteUploadState::ReadDedupHead
            | CompleteUploadState::ReadDedupVersion
            | CompleteUploadState::ReadDedupLocation
            | CompleteUploadState::ReadDedupProvider
            | CompleteUploadState::ReadDedupClaim => self.dedup_read(result.value()?),
            CompleteUploadState::WriteBlobLocation => {
                result.done()?;
                self.read_object_lookup()
            }
            CompleteUploadState::ReadObjectLookup => self.object_lookup_read(result.values()?),
            CompleteUploadState::ReadLivenessVersion => self.liveness_read(result.value()?),
            CompleteUploadState::ReadLivenessLocation => self.match_read(result.value()?),
            CompleteUploadState::WriteBlobHead => {
                result.done()?;
                self.head_written()
            }
            CompleteUploadState::DeleteWatch => {
                result.done()?;
                self.write_path_index()
            }
            CompleteUploadState::ReadRegistered => self.registered_read(result.value()?),
            CompleteUploadState::DropStagedLocation => {
                result.done()?;
                self.write_object_metadata()
            }
            CompleteUploadState::ReadTrail => self.trail_read(result),
            CompleteUploadState::WritePathIndex => {
                result.done()?;
                self.write_version()
            }
            CompleteUploadState::WriteVersionRecord => {
                result.done()?;
                self.version_written()
            }
            CompleteUploadState::WriteEnvelope => {
                result.done()?;
                self.write_owner()
            }
            CompleteUploadState::WriteCopyOwner => {
                result.done()?;
                self.register_managed_copy()
            }
            CompleteUploadState::RegisterManagedCopy => {
                result.done()?;
                self.write_object_metadata()
            }
            CompleteUploadState::WriteObjectMetadata => {
                result.done()?;
                self.delete_upload_records()
            }
            CompleteUploadState::ReadUploadRecord => self.upload_record_read(result.value()?),
            CompleteUploadState::CountUpload => {
                result.done()?;
                self.delete_records()
            }
            CompleteUploadState::DeleteUploadRecords => {
                result.done()?;
                self.records_deleted()
            }
            CompleteUploadState::ReadImportRule => self.import_rule_read(result.values()?),
            CompleteUploadState::ReadReaders => self.readers_read(result),
            CompleteUploadState::RetireIntent => {
                result.done()?;
                self.write_obligation()
            }
            CompleteUploadState::WriteCleanupRecords => {
                result.done()?;
                self.cleanup_written()
            }
            CompleteUploadState::WriteReplicationObligation => {
                result.done()?;
                self.obligation_written()
            }
            CompleteUploadState::EnforceQuota => self.handle_enforce_quota(result),
            CompleteUploadState::UpdateUsage => self.handle_usage_update(result),
            CompleteUploadState::CloseInventory => self.handle_inventory_closed(result),
            CompleteUploadState::RowFence => self.fence_answered(result),
            CompleteUploadState::WriteReceipt => {
                result.done()?;
                Ok(self.observed(self.finalize_result()?))
            }
            CompleteUploadState::Error => Err(CompleteUploadError::InvalidOperationState),
        }
    }

    fn transaction(&self) -> TransactionMode {
        match self.finalizing {
            true => TransactionMode::Write,
            false => TransactionMode::None,
        }
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            CompleteUploadError::NoSuchUpload
                | CompleteUploadError::UploadTargetMismatch
                | CompleteUploadError::UploadNotOpen
                | CompleteUploadError::CompletionInProgress
                | CompleteUploadError::ObjectExists
                | CompleteUploadError::PreconditionFailed
                | CompleteUploadError::ReceiptMismatch
                | CompleteUploadError::HeadChanged
                | CompleteUploadError::FenceTaken
        )
    }

    fn rolled_back(&mut self) {
        self.rolled_back = true;
    }

    /// Reopens a record the mark may have left completing, rolls the composed object back and
    /// releases its reservation; the runner makes these calls in order before the run ends.
    /// The finalize child leaves all of it to its parent.
    fn abort(&mut self) -> Vec<IoCall> {
        if self.finalizing {
            if self.head_pointer.is_some() && !self.rolled_back {
                return crate::s3::observe_heads(&self.input.bucket, vec![self.input.key.clone()])
                    .into_iter()
                    .collect();
            }
            return Vec::new();
        }
        // The finalize was cut off: its commit may have applied.
        if self.state == CompleteUploadState::Finalize {
            self.preserve_blob();
        }
        let mut calls = Vec::new();
        if self.marked && !self.reset_done {
            self.reset_done = true;
            let reopen = ReopenUpload {
                input: self.input.clone(),
                plan: self.plan(),
                reclaim_pending: self.reclaim_pending,
                recheck_pending: self.recheck_pending,
                step: ReopenStep::ReadRecord,
            };
            calls.push(IoCall::child(reopen));
        }
        let works = self.rollback_works();
        if let Some(location) = self.rollback.take() {
            calls.push(IoCall::child(RollbackWrite::new(location)));
        }
        for work in works {
            if let BlobCleanupWork::ReconcileWrite {
                location,
                owner: WriteOwner::Upload { upload_id },
            } = work
            {
                let keep = KeepUploadTarget {
                    upload_id,
                    attempt_ms: self.input.now_ms,
                    location,
                    written: false,
                };
                calls.push(IoCall::child(keep));
                continue;
            }
            match work.to_bytes() {
                Ok(value) => {
                    let key = cleanup_key(&work, self.ids.mint(self.now_ms));
                    let row = (BLOB_CLEANUP_KEYSPACE, key, value.into());
                    calls.push(IoCall::Write(vec![row]));
                }
                Err(error) => warn!(%error, "A multipart cleanup row could not be encoded"),
            }
        }
        if let Some(id) = self.cleanup.take_release() {
            calls.push(Effect::blob(BlobEffect::ReleaseReservation { id }).into());
        }
        calls
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl CompleteUploadOperation {
    pub fn new(input: CompleteUploadInput) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            state: CompleteUploadState::Init,
            input,
            finalizing: false,
            digest: None,
            upload_record: None,
            marked: false,
            upload_parts: Vec::new(),
            resolved_parts: Vec::new(),
            composed_location: None,
            reconcile_location: None,
            delete_location: None,
            rollback: None,
            cleanup: WriteCleanup::default(),
            final_location: None,
            composite_hashes: HashMap::new(),
            version_id: None,
            version_created_at: None,
            existing_pointer: None,
            new_blob: false,
            stored_copy: None,
            replaced: false,
            was_live: false,
            released_bytes: 0,
            usage_update: None,
            quota_gate: None,
            rocrate_limits: RoCrateLimits::default(),
            restrictions: None,
            stored_policies: Vec::new(),
            bucket_policies: Vec::new(),
            gate_context: None,
            gated_bucket: None,
            compression: Compression::Off,
            set_hint: None,
            binding: None,
            head_pointer: None,
            version_epoch: OriginalEpoch::default(),
            authority: None,
            close: None,
            reset_done: false,
            conflicts: 0,
            compose_share: None,
            selected_parts: HashMap::new(),
            selected_bytes: 0,
            envelope: None,
            envelope_bytes: 0,
            reclaim_pending: false,
            recheck_pending: false,
            routing: None,
            plain: None,
            plain_places: Vec::new(),
            plain_stat_at: None,
            plain_owned: false,
            plain_recorded: None,
            plain_counts: None,
            plain_path: None,
            plain_version: None,
            plain_etag: None,
            pending_compose: None,
            registered: false,
            dedup: None,
            dedup_checked: false,
            trail_scan: None,
            written_intent: Vec::new(),
            readers: Default::default(),
            version_origin: None,
            watch_present: false,
            rolled_back: false,
            create_only: false,
            if_match: None,
            refusal: None,
            receipt: false,
            expected_head: None,
            row_fence: None,
            table: None,
        }
    }

    /// Admits the completion on a table bucket as `table`, checked in the finalize transaction.
    pub fn with_table(mut self, table: TableWrite) -> Self {
        self.table = Some(table);
        self
    }

    /// Refuses the completion with `HeadChanged` unless the key's head is still `head`.
    pub fn with_expected_head(mut self, head: Option<Ulid>) -> Self {
        self.expected_head = Some(head);
        self
    }

    /// Refuses the completion with `FenceTaken` unless its finalize transaction still reads each
    /// guard as given; each receipt key then records the version id in that transaction.
    pub fn with_fence(
        mut self,
        guards: Vec<(&'static str, Key, Option<Value>)>,
        receipts: Vec<(&'static str, Key)>,
    ) -> Self {
        self.row_fence = Some(RowFence::new(guards, receipts));
        self
    }

    /// Publishes a query result only while its expiry intent stays open.
    pub fn with_result_fence(mut self, fence: ResultFence) -> Self {
        self.row_fence = Some(RowFence::for_result(fence));
        self
    }

    /// Checks the destination ETag in the publication transaction.
    pub fn with_if_match(mut self, condition: ObjectIfMatch) -> Self {
        self.if_match = Some(condition);
        self
    }

    /// Refuses the completion with `ObjectExists` while a live object holds the key.
    pub fn create_only(mut self) -> Self {
        self.create_only = true;
        self
    }

    /// Creates only and commits a receipt with the publication, so a retry naming the same parts
    /// replays the original version and ETag. Table buckets complete this way.
    pub fn with_receipt(mut self) -> Self {
        self.create_only = true;
        self.receipt = true;
        self
    }

    /// The origin the completed version records; an upload without a client by default.
    pub fn with_version_origin(mut self, origin: VersionOrigin) -> Self {
        self.version_origin = Some(origin);
        self
    }

    pub fn with_rocrate_limits(mut self, limits: RoCrateLimits) -> Self {
        self.rocrate_limits = limits;
        self
    }

    /// The uploader's credential restrictions, persisted on the durable
    /// replication obligation so a scoped upload cannot escalate. The gate
    /// destination: omitting it fails every governed completion closed.
    pub fn with_gate(mut self, context: GateContext) -> Self {
        self.gate_context = Some(context);
        self
    }

    pub fn with_restrictions(mut self, restrictions: Option<Vec<PathRestriction>>) -> Self {
        self.restrictions = restrictions;
        self
    }

    fn call(&mut self, state: CompleteUploadState, call: IoCall) -> Turn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn effect(&mut self, state: CompleteUploadState, effect: Effect) -> Turn {
        self.call(state, effect.into())
    }

    /// Subject generation the gate admitted this completion under; zero for an
    /// ungoverned object, which no subject ever evaluated.
    fn stored_subject(&self) -> u64 {
        self.gated_bucket
            .as_ref()
            .and_then(|gated| gated.subject_generation)
            .unwrap_or_default()
    }

    fn sealed(&self) -> bool {
        (self.upload_record.as_ref()).is_some_and(|upload| upload.encryption.is_some())
    }

    fn plan(&self) -> Option<SealPlan> {
        let upload = self.upload_record.as_ref()?;
        upload.encryption.map(|encryption| encryption.plan)
    }

    fn in_place_target(&self, location: &BackendLocation) -> bool {
        self.upload_record
            .as_ref()
            .and_then(|upload| upload.backend_upload.as_ref())
            .is_some_and(|upload| upload.location.same_object(location))
    }

    /// The cleanup row that reconciles a composed object whose commit outcome is unknown.
    fn reconcile_work(&self, location: BackendLocation) -> BlobCleanupWork {
        let Some(blake3) = location
            .get_blake3()
            .and_then(|hash| <[u8; 32]>::try_from(hash).ok())
        else {
            return BlobCleanupWork::ReconcileReservation { location };
        };
        let (realm_id, ttl_ms) = (self.input.realm_id, self.rocrate_limits.holder_ttl_ms);
        // Distributed buckets are found through their content indexes, not the DHT.
        let announce = self.binding.is_none();
        // An in-place object is the only copy of its parts: a commit that did not land must
        // leave it to the upload, one that did to its version.
        let owner = match self.in_place_target(&location) {
            true => WriteOwner::CompletedUpload {
                upload_id: self.input.upload_id,
                blake3,
                realm_id,
                ttl_ms,
                announce,
            },
            false => WriteOwner::Blob {
                blake3,
                realm_id,
                ttl_ms,
                announce,
            },
        };
        BlobCleanupWork::ReconcileWrite { location, owner }
    }

    /// The rows that roll the composed object back. An in-place object is the only copy of its
    /// parts, so a retry completes from it; any other is deleted by a rollback child.
    fn rollback_works(&mut self) -> Vec<BlobCleanupWork> {
        let mut works = Vec::new();
        if let Some(location) = self.reconcile_location.take() {
            works.push(self.reconcile_work(location));
        }
        if let Some(location) = self.delete_location.take() {
            works.push(BlobCleanupWork::DeleteBlob { location });
        }
        match self.composed_location.take() {
            Some(location) if self.in_place_target(&location) => {
                let upload_id = self.input.upload_id;
                works.push(BlobCleanupWork::ReconcileWrite {
                    location,
                    owner: WriteOwner::Upload { upload_id },
                });
            }
            Some(location) => self.rollback = Some(location),
            None => {}
        }
        works
    }

    /// Keeps the composed object for reconciliation after a finalize whose commit may have
    /// applied: its record may already be gone, so it is not reopened either.
    fn preserve_blob(&mut self) {
        self.reset_done = true;
        if self.reconcile_location.is_none() {
            let location = self
                .composed_location
                .take()
                .or_else(|| self.delete_location.take());
            self.reconcile_location = location;
        }
        self.cleanup.clear_release();
    }

    fn validate_checksum_contract(
        input: &mut CompleteUploadInput,
        record: &MultipartUpload,
    ) -> Result<(), CompleteUploadError> {
        let Some(hint) = record.checksum_hint.as_ref() else {
            return Ok(());
        };

        if !input.checksum_type_explicit {
            input.checksum_type = hint.checksum_type;
        }
        if input.checksum_type_explicit && hint.checksum_type != input.checksum_type {
            return Err(CompleteUploadError::ChecksumContractMismatch);
        }

        if let Some(algorithm) = hint.algorithm
            && (input.checksum_algorithm.is_some() || !input.expected_checksums.is_empty())
        {
            let matching_expected = input
                .expected_checksums
                .iter()
                .any(|checksum| checksum.algorithm == algorithm);
            if input.checksum_algorithm != Some(algorithm) || !matching_expected {
                return Err(CompleteUploadError::ChecksumContractMismatch);
            }
        }

        Ok(())
    }

    fn alias_context(&self) -> Result<HeadAliasContext, CompleteUploadError> {
        let Some(upload_record) = self.upload_record.as_ref() else {
            return Err(CompleteUploadError::CompleteUploadFailed);
        };

        Ok(HeadAliasContext::new(
            self.input.realm_id,
            upload_record.group_id,
            self.input.node_id,
            self.input.bucket.clone(),
            self.input.key.clone(),
        ))
    }

    fn receipt_key(&self) -> Result<Key, CompleteUploadError> {
        let input = &self.input;
        let key = UploadReceiptKey::new(input.upload_id, &input.bucket, &input.key);
        Ok(key.to_bytes()?.into())
    }

    fn read_receipt(&mut self) -> Turn {
        self.digest = Some(request_digest(&self.input)?);
        let read = read_row(UPLOAD_RECEIPT_KEYSPACE, self.receipt_key()?);
        self.call(CompleteUploadState::ReadReceipt, read)
    }

    /// The upload record is gone once a completion committed, so its receipt answers a retry.
    fn receipt_read(&mut self, value: Option<Value>) -> Turn {
        let receipt = value.map(|value| UploadReceipt::from_bytes(&value));
        let receipt = receipt.transpose()?;
        let Some(receipt) = receipt.filter(|receipt| !receipt.expired(self.input.now_ms)) else {
            return self.mark_upload();
        };
        if Some(receipt.parts_digest) != self.digest {
            return Err(CompleteUploadError::ReceiptMismatch);
        }
        Ok(Next::Done(CompleteUploadResult {
            location: receipt.location,
            version_id: receipt.version_id,
            checksum_type: receipt.checksum_type,
            response_hashes: receipt.response_hashes.into_iter().collect(),
            part_count: usize::try_from(receipt.part_count).unwrap_or(usize::MAX),
        }))
    }

    /// The receipt row of `result` and its expiry index row, committed in the finalize
    /// transaction.
    pub(super) fn receipt_rows(
        &self,
        result: &CompleteUploadResult,
    ) -> Result<Vec<(&'static str, Key, Value)>, CompleteUploadError> {
        let digest = self
            .digest
            .ok_or(CompleteUploadError::CompleteUploadFailed)?;
        let receipt = UploadReceipt {
            parts_digest: digest,
            version_id: result.version_id,
            location: result.location.clone(),
            checksum_type: result.checksum_type,
            response_hashes: result.response_hashes.clone().into_iter().collect(),
            part_count: result.part_count as u64,
            expires_at_ms: self.input.now_ms.saturating_add(RECEIPT_TTL_MS),
        };
        let value = receipt.to_bytes()?.into();
        let key = self.receipt_key()?;
        let due = receipt_expiry_key(receipt.expires_at_ms, &key);
        Ok(vec![
            (UPLOAD_RECEIPT_KEYSPACE, key, value),
            (RECEIPT_EXPIRY_KEYSPACE, due.into(), Vec::new().into()),
        ])
    }

    fn mark_upload(&mut self) -> Turn {
        let mark = MarkCompleting {
            input: self.input.clone(),
            record: None,
        };
        self.call(CompleteUploadState::MarkUpload, IoCall::child(mark))
    }

    fn upload_marked(&mut self, result: IoResult) -> Turn {
        let (record, checksum_type) = match result.child::<Marked, CompleteUploadError>()? {
            Ok(marked) => marked,
            // A commit that may have applied leaves the record completing: reopen it.
            Err(CompleteUploadError::StorageError(error)) if !error.proves_no_commit() => {
                self.marked = true;
                return Err(error.into());
            }
            Err(error) => return Err(error),
        };
        self.marked = true;
        self.input.checksum_type = checksum_type;
        self.upload_record = Some(record);
        self.read_parts(None)
    }

    fn compose_reserved(&mut self, event: Event) -> Turn {
        match event.into_blob() {
            Ok(BlobEvent::ComposeReserved { share }) => {
                self.compose_share = Some(share);
                self.read_parts(None)
            }
            Ok(BlobEvent::Error(error)) => Err(error.into()),
            _ => Err(CompleteUploadError::InvalidOperationState),
        }
    }

    /// Piece records are large, so the parts of an encrypted upload are first read for their sizes
    /// alone: the composition's share comes before any record is kept.
    fn sizing(&self) -> bool {
        let upload = self.upload_record.as_ref();
        self.compose_share.is_none() && upload.is_some_and(|upload| upload.encryption.is_some())
    }

    /// Reads one page of part rows; only the selected parts keep their piece records.
    fn read_parts(&mut self, after: Option<Key>) -> Turn {
        let prefix = MultipartPartKey::prefix(self.input.upload_id)?;
        let page = IoCall::Page {
            space: UPLOAD_PART_KEYSPACE,
            prefix: prefix.into(),
            after,
            limit: PART_PAGE,
        };
        self.call(CompleteUploadState::ReadUploadParts, page)
    }

    /// Keeps every part as cleanup metadata without its piece record, and the selected parts
    /// in full.
    fn collect_parts(&mut self, values: Vec<(Key, Value)>) -> Result<(), CompleteUploadError> {
        let requested: std::collections::HashSet<u16> = (self.input.completed_parts.iter())
            .map(|part| part.part_number)
            .collect();
        let sizing = self.sizing();
        for (key, value) in values {
            let part_key = MultipartPartKey::from_bytes(key.as_ref())?;
            let mut part_record = MultipartPart::from_bytes(value.as_ref())?;
            if requested.contains(&part_key.part_number) {
                if sizing || self.compose_share.is_some() {
                    let limit = aruna_core::structs::storage::pithos::MAX_SIZE;
                    self.selected_bytes = self
                        .selected_bytes
                        .checked_add(part_record.location.blob_size)
                        .filter(|size| *size <= limit)
                        .ok_or(BlobError::SizeLimitExceeded { limit })?;
                }
                if !sizing {
                    self.selected_parts
                        .insert(part_key.part_number, part_record.clone());
                }
            }
            if sizing {
                continue;
            }
            part_record.piece = None;
            self.upload_parts.push(part_record);
        }
        Ok(())
    }

    fn extract_requested_parts(
        &mut self,
        values: Vec<(Key, Value)>,
    ) -> Result<(Vec<MultipartPart>, Vec<MultipartPart>), CompleteUploadError> {
        if self.input.completed_parts.is_empty() {
            return Err(CompleteUploadError::MissingParts);
        }
        self.collect_parts(values)?;
        let mut all_parts = std::mem::take(&mut self.selected_parts);
        let upload_parts = std::mem::take(&mut self.upload_parts);

        let mut previous = None;
        let mut resolved = Vec::with_capacity(self.input.completed_parts.len());
        let required_checksum_algorithm = self
            .upload_record
            .as_ref()
            .and_then(|upload| upload.checksum_hint.as_ref())
            .filter(|hint| hint.checksum_type == MultipartChecksumType::Composite)
            .and_then(|hint| hint.algorithm);
        for requested in &self.input.completed_parts {
            if previous.is_some_and(|prev| requested.part_number <= prev) {
                return Err(CompleteUploadError::InvalidPartOrder);
            }
            previous = Some(requested.part_number);

            let Some(record) = all_parts.remove(&requested.part_number) else {
                return Err(CompleteUploadError::InvalidPart);
            };
            // Compose stays same-backend: a part elsewhere means a routing bug.
            if let Some(upload) = self.upload_record.as_ref()
                && record.location.backend != upload.backend
            {
                return Err(CompleteUploadError::BackendMismatch);
            }
            validate_requested_part(requested, &record, required_checksum_algorithm)?;
            resolved.push(record);
        }

        if resolved
            .iter()
            .take(resolved.len().saturating_sub(1))
            .any(|part| part.location.blob_size < 5 * 1024 * 1024)
        {
            return Err(CompleteUploadError::EntityTooSmall);
        }

        if self.input.object_size.is_some_and(|size| {
            size != resolved
                .iter()
                .map(|part| part.location.blob_size)
                .sum::<u64>()
        }) {
            return Err(CompleteUploadError::InvalidObjectSize);
        }

        Ok((resolved, upload_parts))
    }

    fn upload_parts_read(&mut self, result: IoResult) -> Turn {
        let (values, next) = result.page()?;
        if let Some(next) = next.filter(|_| values.len() == PART_PAGE) {
            self.collect_parts(values)?;
            return self.read_parts(Some(next));
        }
        if self.sizing() {
            self.collect_parts(values)?;
            let content = std::mem::take(&mut self.selected_bytes);
            let reserve = Effect::blob(BlobEffect::ReserveCompose { content });
            return self.effect(CompleteUploadState::ReserveCompose, reserve);
        }

        let (resolved, upload_parts) = self.extract_requested_parts(values)?;
        self.composite_hashes = compute_composite_hashes(&resolved)?;
        self.upload_parts = upload_parts;
        self.resolved_parts = resolved;

        // The destination default is read before the compose, so the gate that
        // admits the object sees the refs the version would actually carry.
        let bucket = read_row(S3_BUCKET_KEYSPACE, self.input.bucket.as_bytes().to_vec());
        self.call(CompleteUploadState::ReadGateBucket, bucket)
    }

    fn handle_gate_bucket(&mut self, value: Option<Value>) -> Turn {
        let bucket = (value.as_ref())
            .map(|value| BucketInfo::from_bytes(value.as_ref()))
            .transpose()?;
        self.compression = (bucket.as_ref())
            .map(|bucket| bucket.compression)
            .unwrap_or_default();
        self.binding = (bucket.as_ref()).and_then(|bucket| bucket.distribution.clone());
        self.set_hint = self.binding.as_ref().map(DistributionBinding::hint);
        let inherited = (self.upload_record.as_ref())
            .map(|upload| upload.placement_policies.clone())
            .unwrap_or_default();
        let refs = union_refs(&GatedBucket::observe(bucket.as_ref()).policies, &inherited)?;
        self.gated_bucket = Some(
            GatedBucket::observe(bucket.as_ref())
                .stored_under(self.gate_context.as_ref(), !refs.is_empty()),
        );
        let group_id = (bucket.as_ref())
            .map(|bucket| bucket.group_id)
            .or_else(|| self.upload_record.as_ref().map(|upload| upload.group_id));
        match write_gate(self.gate_context.as_ref(), &refs, group_id)? {
            None => self.compose_blob(),
            Some(gate) => self.call(CompleteUploadState::PolicyGate, IoCall::child(gate)),
        }
    }

    fn gate_passed(&mut self, result: IoResult) -> Turn {
        let outcome = result.child::<PolicyGateOutcome, ReadPolicyError>()?;
        let outcome = outcome.map_err(PolicyGateError::from)?;
        gate_decision(outcome)?;
        self.compose_blob()
    }

    fn compose_blob(&mut self) -> Turn {
        match self.binding.as_ref() {
            Some(binding) => {
                let reads = IoCall::Read(authority_reads(binding.set_id));
                self.call(CompleteUploadState::ReadRecord, reads)
            }
            None => self.compose_upload(),
        }
    }

    fn record_checked(&mut self, values: Vec<Option<Value>>) -> Turn {
        let binding = self.binding.as_ref();
        let binding = binding.ok_or(CompleteUploadError::InvalidOperationState)?;
        // An upload opened before its range was fenced may still complete during the grace.
        let answer = Event::Storage(StorageEvent::BatchReadResult {
            values: keyed(&values),
        });
        let authority = record_completion(binding, &self.input.key, answer)?;
        self.version_epoch = authority.epoch;
        self.authority = Some(authority);
        self.compose_upload()
    }

    fn compose_upload(&mut self) -> Turn {
        let upload = self.upload_record.as_ref();
        let upload = upload.ok_or(CompleteUploadError::InvalidOperationState)?;
        if let Some(encryption) = upload.encryption {
            // Sealed pieces compose without a key; the adapter checks every record.
            if self.resolved_parts.iter().any(|part| part.piece.is_none()) {
                return Err(CompleteUploadError::InvalidPart);
            }
            let resolved =
                ResolvedBackend::new(upload.backend.clone(), upload.storage_class.clone())
                    .with_compression(encryption.compression)
                    .with_encryption(Some(encryption.plan));
            // The operation keeps its clone while it holds the piece records.
            let share = self.compose_share.clone();
            let share = share.ok_or(CompleteUploadError::InvalidOperationState)?;
            let compose = BlobEffect::ComposePieces {
                bucket: self.input.bucket.clone(),
                key: self.input.key.clone(),
                resolved,
                created_by: self.input.created_by,
                parts: self.resolved_parts.clone(),
                share,
            };
            return self.compose(Effect::blob(compose).into());
        }
        if let Some(turn) = self.plain_compose() {
            return turn;
        }
        let bucket = &self.input.bucket;
        if (self.routing.as_ref()).is_some_and(|routing| routing.mapped(bucket)) {
            return Err(CompleteUploadError::Unmapped);
        }
        if let Some(call) = self.complete_provider(false) {
            return self.compose(call);
        }
        let parts = (self.resolved_parts.iter())
            .map(|part| part.location.clone())
            .collect();
        let call = self.compose_parts(parts)?;
        self.compose(call)
    }

    fn compose(&mut self, call: IoCall) -> Turn {
        self.call(CompleteUploadState::ComposeBlob, call)
    }

    /// Completes the provider upload the parts streamed into, where the record has one.
    fn complete_provider(&self, if_not_exists: bool) -> Option<IoCall> {
        let backend_upload = self.upload_record.as_ref()?.backend_upload.clone()?;
        let streamed = (self.upload_parts.iter()).filter(|part| part.location.partial);
        let complete = BlobEffect::CompleteUpload {
            backend_upload: Box::new(backend_upload),
            parts: self.resolved_parts.clone(),
            streamed: streamed.map(|part| part.part_number).collect(),
            compression: self.compression,
            if_not_exists,
        };
        Some(Effect::blob(complete).into())
    }

    fn compose_parts(&self, parts: Vec<BackendLocation>) -> Result<IoCall, CompleteUploadError> {
        let upload = self.upload_record.as_ref();
        let upload = upload.ok_or(CompleteUploadError::InvalidOperationState)?;
        let pinned = ResolvedBackend::new(upload.backend.clone(), upload.storage_class.clone())
            .with_compression(self.compression);
        let compose = BlobEffect::Compose {
            bucket: self.input.bucket.clone(),
            key: self.input.key.clone(),
            resolved: pinned,
            created_by: self.input.created_by,
            parts,
            plain: None,
        };
        Ok(Effect::blob(compose).into())
    }

    fn handle_blob_composed(&mut self, event: Event) -> Turn {
        let mut location = match event.into_blob() {
            Ok(BlobEvent::WriteFinished { location }) => location,
            Ok(BlobEvent::PlainWritten {
                location,
                version,
                etag,
            }) => {
                self.plain_version = version;
                self.plain_etag = etag;
                location
            }
            Ok(BlobEvent::Error(BlobError::PathTaken)) => return self.plain_taken(),
            Ok(BlobEvent::Error(BlobError::WriteCleanup { location, .. })) => {
                self.cleanup.set_release(location.ulid);
                self.delete_location = Some(location);
                return Err(CompleteUploadError::CompleteUploadFailed);
            }
            Ok(BlobEvent::Error(error)) => return Err(error.into()),
            _ => return Err(CompleteUploadError::InvalidOperationState),
        };
        // A compression changed since the upload opened composes the bytes again, except at a
        // tenant path. The target row keeps the provider object until the upload is gone.
        if EncodingClass::from(self.compression) != location.format.encoding().setting()
            && self.in_place_target(&location)
            && !location.is_external()
        {
            let call = self.compose_parts(vec![location])?;
            return self.compose(call);
        }
        // A sealed object has no full-object digest; its CRCs combine from the parts.
        if location.format.bucket_key().is_some() {
            let parts = self.resolved_parts.iter();
            let parts = parts.map(|part| (&part.location.hashes, part.location.blob_size));
            location
                .hashes
                .extend(combine_crcs(parts).unwrap_or_default());
        }
        self.composed_location = Some(location.clone());
        self.final_location = None;

        let hashes = match self.input.checksum_type {
            MultipartChecksumType::FullObject => &location.hashes,
            MultipartChecksumType::Composite => &self.composite_hashes,
        };

        for expected in &self.input.expected_checksums {
            let Some(actual) = hashes.get(expected.algorithm.hash_key()) else {
                return Err(CompleteUploadError::MissingExpectedChecksum(
                    expected.algorithm.s3_name(),
                ));
            };
            if actual != &expected.digest {
                return Err(CompleteUploadError::ChecksumMismatch(
                    expected.algorithm.s3_name(),
                ));
            }
        }
        if let Some(turn) = self.write_evidence() {
            return turn;
        }
        self.read_stored_copy()
    }

    /// A location row is no proof of bytes, so the copy the composed object would give way to
    /// is asked for at the backend before the finalize transaction. A tenant path has its own row.
    fn read_stored_copy(&mut self) -> Turn {
        if let Some(turn) = self.read_current() {
            return turn;
        }
        let composed = self
            .composed_location
            .as_ref()
            .filter(|location| !location.is_external());
        let Some(key) = composed.and_then(|composed| composed.location_key().ok()) else {
            return self.start_finalize();
        };
        let read = read_row(BLOB_LOCATIONS_KEYSPACE, key.to_bytes());
        self.call(CompleteUploadState::ReadStoredCopy, read)
    }

    fn stored_copy_read(&mut self, value: Option<Value>) -> Turn {
        let stored = value.map(|value| BackendLocation::from_bytes(value.as_ref()));
        match stored.transpose()? {
            Some(location) if Some(&location) != self.composed_location.as_ref() => {
                self.stored_copy = Some(location.clone());
                let stat = BlobEffect::StatCopy { location };
                self.effect(CompleteUploadState::StatStoredCopy, Effect::blob(stat))
            }
            _ => self.start_finalize(),
        }
    }

    /// A copy the backend reports missing, or cannot report on, never replaces the composed
    /// object.
    fn stored_copy_stat(&mut self, event: Event) -> Turn {
        match event.into_blob() {
            Ok(BlobEvent::CopyStat { exists: true }) => {}
            Ok(BlobEvent::CopyStat { exists: false } | BlobEvent::Error(_)) => {
                self.stored_copy = None;
            }
            _ => return Err(CompleteUploadError::InvalidOperationState),
        }
        self.start_finalize()
    }

    /// Hands the state the finalize needs to its child; the parent keeps it all, so a finalize
    /// that lost a conflict can run again.
    fn finalize_child(&mut self) -> Self {
        let mut child = Self::new(self.input.clone());
        child.finalizing = true;
        child.digest = self.digest;
        child.state = CompleteUploadState::CheckPurgeFinalize;
        child.upload_record = self.upload_record.clone();
        child.upload_parts = self.upload_parts.clone();
        child.resolved_parts = self.resolved_parts.clone();
        child.composed_location = self.composed_location.clone();
        child.stored_copy = self.stored_copy.clone();
        child.composite_hashes = self.composite_hashes.clone();
        child.version_id = self.version_id;
        child.rocrate_limits = self.rocrate_limits.clone();
        child.restrictions = self.restrictions.clone();
        child.gated_bucket = self.gated_bucket.clone();
        child.compression = self.compression;
        child.set_hint = self.set_hint;
        child.binding = self.binding.clone();
        child.version_epoch = self.version_epoch;
        child.authority = self.authority.clone();
        child.plain = self.plain.clone();
        child.plain_owned = self.plain_owned;
        child.plain_recorded = self.plain_recorded;
        child.plain_path = self.plain_path.clone();
        child.plain_version = self.plain_version.clone();
        child.plain_etag = self.plain_etag.clone();
        child.written_intent = self.written_intent.clone();
        child.version_origin = self.version_origin.clone();
        child.create_only = self.create_only;
        child.if_match.clone_from(&self.if_match);
        child.receipt = self.receipt;
        child.expected_head = self.expected_head;
        child.row_fence = self.row_fence.clone();
        child.table = self.table;
        child
    }

    fn start_finalize(&mut self) -> Turn {
        let child = self.finalize_child();
        self.call(CompleteUploadState::Finalize, IoCall::child(child))
    }

    /// A commit with unknown outcome may already own the composed object, so only a proven
    /// refusal rolls it back; the rest moves to the reconciliation queue.
    fn finalized(&mut self, result: IoResult) -> Turn {
        let error = match result.child::<CompleteUploadResult, CompleteUploadError>()? {
            Ok(result) => return Ok(self.finished(result)),
            Err(error) => error,
        };
        // Mark the intent before a refused completion can be recovered as an import.
        if matches!(
            error,
            CompleteUploadError::ObjectExists
                | CompleteUploadError::PreconditionFailed
                | CompleteUploadError::QuotaExceeded { .. }
        ) && let Some(turn) = self.mark_refused_intent()
        {
            self.refusal = Some(error);
            return turn;
        }
        self.state = CompleteUploadState::Error;
        let sealed = self.sealed();
        match &error {
            CompleteUploadError::StorageError(storage) => {
                self.recheck_pending = sealed && *storage == StorageError::TransactionConflict;
                if *storage == StorageError::TransactionConflict
                    && self.conflicts < CONFLICT_RETRIES
                {
                    self.conflicts += 1;
                    return self.finalize_later();
                }
                if !storage.proves_no_commit()
                    && let Some(location) = self.composed_location.take()
                {
                    warn!(
                        event = "complete_multipart_upload.commit_outcome_unknown",
                        backend = %location.backend,
                        blob_size = location.blob_size,
                        error = %storage,
                        "Queuing the composed object for reconciliation"
                    );
                    self.reconcile_location = Some(location);
                }
            }
            CompleteUploadError::BucketKey(_) => self.reclaim_pending = sealed,
            CompleteUploadError::BlobError(BlobError::Abe(
                AbeError::Parameters | AbeError::Epoch,
            )) => self.reclaim_pending = true,
            _ => {}
        }
        Err(error)
    }

    /// Spreads completions that lost one row apart; the upload id's random tail seeds the jitter.
    fn finalize_later(&mut self) -> Turn {
        let seed = self.input.upload_id.to_bytes();
        let attempt = usize::from(self.conflicts.saturating_sub(1));
        let wait = conflict_backoff(attempt, &seed[8..]);
        self.call(CompleteUploadState::FinalizeBackoff, IoCall::Delay(wait))
    }

    /// The reservation of the composed object is released and the follow-up work woken once
    /// the finalize committed.
    fn finished(&mut self, result: CompleteUploadResult) -> Next<CompleteUploadResult> {
        // The finalize deleted the record, so nothing is left to reopen.
        self.reset_done = true;
        let opening = self.opening_call();
        let mut calls = Vec::new();
        if let Some(location) = self.composed_location.take() {
            let release = BlobEffect::ReleaseReservation { id: location.ulid };
            calls.push(Effect::blob(release).into());
        }
        calls.push(schedule_snapshot_publish().into());
        calls.push(schedule_cleanup_effect().into());
        // A pending archive is hashed at once when its key is unlocked, also in this session.
        let pending = Some(&result.location).filter(|location| location.get_blake3().is_none());
        if let Some(key) = pending.and_then(|location| location.format.bucket_key()) {
            let wake = TaskEffect::ShortenTimer {
                key: TaskKey::PromotePending {
                    bucket_id: key.bucket_id,
                    generation: key.generation,
                },
                after: std::time::Duration::ZERO,
            };
            calls.push(Effect::Task(wake).into());
        }
        calls.extend(opening);
        Next::Then {
            output: result,
            calls,
        }
    }
}

/// The key of a cleanup row: a reconciled object by its id, so a second one replaces it.
fn cleanup_key(work: &BlobCleanupWork, fresh: Ulid) -> Key {
    match work {
        BlobCleanupWork::ReconcileWrite { location, .. } => {
            location.ulid.to_bytes().to_vec().into()
        }
        _ => fresh.to_bytes().to_vec().into(),
    }
}

/// The digest of what a completion asks for, the same fields the in-memory join compares: its
/// parts with unquoted ETags and part checksums, whole-object checksums, checksum kind and size.
fn request_digest(input: &CompleteUploadInput) -> Result<[u8; 32], ConversionError> {
    let mut hasher = blake3::Hasher::new();
    let mut field = |bytes: &[u8]| {
        hasher.update(&(bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    };
    field(&(input.completed_parts.len() as u64).to_be_bytes());
    for part in &input.completed_parts {
        field(&part.part_number.to_be_bytes());
        let etag = part.etag.as_deref().map(|etag| etag.trim_matches('"'));
        field(etag.unwrap_or_default().as_bytes());
        checksum_fields(&mut field, &part.expected_checksums)?;
    }
    checksum_fields(&mut field, &input.expected_checksums)?;
    field(&postcard::to_allocvec(&input.checksum_algorithm)?);
    field(&postcard::to_allocvec(&input.checksum_type)?);
    field(&[u8::from(input.checksum_type_explicit)]);
    field(&postcard::to_allocvec(&input.object_size)?);
    Ok(*hasher.finalize().as_bytes())
}

fn checksum_fields(
    field: &mut impl FnMut(&[u8]),
    checksums: &[ExpectedChecksum],
) -> Result<(), ConversionError> {
    field(&(checksums.len() as u64).to_be_bytes());
    for checksum in checksums {
        field(&postcard::to_allocvec(&checksum.algorithm)?);
        field(&checksum.digest);
    }
    Ok(())
}

/// The marked record and the checksum type the completion uses.
type Marked = (MultipartUpload, MultipartChecksumType);

/// Marks the upload completing in one transaction, after the purge fence of its key.
#[derive(Debug, PartialEq)]
struct MarkCompleting {
    input: CompleteUploadInput,
    record: Option<MultipartUpload>,
}

impl Operation for MarkCompleting {
    type Output = Marked;
    type Error = CompleteUploadError;

    fn first(&mut self) -> Result<Next<Marked>, CompleteUploadError> {
        let reads = vec![
            (PURGE_FENCE_KEYSPACE, fence_key(&self.input.bucket)),
            (UPLOAD_KEYSPACE, self.upload_key()),
        ];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Marked>, CompleteUploadError> {
        match self.record.take() {
            Some(record) => {
                result.done()?;
                Ok(Next::Done((record, self.input.checksum_type)))
            }
            None => self.marked(result.values()?),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl MarkCompleting {
    fn upload_key(&self) -> Key {
        self.input.upload_id.to_bytes().to_vec().into()
    }

    fn marked(&mut self, values: Vec<Option<Value>>) -> Result<Next<Marked>, CompleteUploadError> {
        let [fence, upload] =
            <[_; 2]>::try_from(values).map_err(|_| CompleteUploadError::InvalidOperationState)?;
        check_fence_row(fence.as_deref(), &self.input.bucket, &self.input.key)?;
        let value = upload.ok_or(CompleteUploadError::NoSuchUpload)?;
        let mut record = MultipartUpload::from_bytes(value.as_ref())?;
        let check = StatusCheck::Takeover {
            now_ms: self.input.now_ms,
        };
        validate_upload(&record, &self.input.bucket, &self.input.key, check)?;
        CompleteUploadOperation::validate_checksum_contract(&mut self.input, &record)?;
        if record.status == MultipartUploadStatus::Completing {
            warn!(
                upload_id = %self.input.upload_id,
                "Taking over a multipart completion whose lease expired"
            );
        }
        record.status = MultipartUploadStatus::Completing;
        record.completing_since_ms = Some(self.input.now_ms);
        let row = (
            UPLOAD_KEYSPACE,
            self.upload_key(),
            record.to_bytes()?.into(),
        );
        self.record = Some(record);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Records an in-place upload's cleanup row only while the upload still exists and no successor
/// took the lease or replaced the target's cleanup owner.
#[derive(Debug, PartialEq)]
struct KeepUploadTarget {
    upload_id: Ulid,
    attempt_ms: u64,
    location: BackendLocation,
    written: bool,
}

impl Operation for KeepUploadTarget {
    type Output = ();
    type Error = CompleteUploadError;

    fn first(&mut self) -> Result<Next<()>, CompleteUploadError> {
        let upload = self.upload_id.to_bytes().to_vec().into();
        let cleanup = self.location.ulid.to_bytes().to_vec().into();
        Ok(Next::Call(IoCall::Read(vec![
            (UPLOAD_KEYSPACE, upload),
            (BLOB_CLEANUP_KEYSPACE, cleanup),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CompleteUploadError> {
        if self.written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let [upload, cleanup] = <[_; 2]>::try_from(result.values()?)
            .map_err(|_| CompleteUploadError::InvalidOperationState)?;
        let Some(value) = upload else {
            return Ok(Next::Done(()));
        };
        let record = MultipartUpload::from_bytes(value.as_ref())?;
        if record.status == MultipartUploadStatus::Completing
            && record.completing_since_ms != Some(self.attempt_ms)
        {
            return Ok(Next::Done(()));
        }
        if let Some(existing) = cleanup.as_deref()
            && !matches!(
                BlobCleanupWork::from_bytes(existing),
                Ok(BlobCleanupWork::ReconcileWrite {
                    owner: WriteOwner::Upload { upload_id },
                    ..
                }) if upload_id == self.upload_id
            )
        {
            return Ok(Next::Done(()));
        }
        let work = BlobCleanupWork::ReconcileWrite {
            location: self.location.clone(),
            owner: WriteOwner::Upload {
                upload_id: self.upload_id,
            },
        };
        let key = cleanup_key(&work, self.location.ulid);
        let row = (BLOB_CLEANUP_KEYSPACE, key, work.to_bytes()?.into());
        self.written = true;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

#[derive(Debug, PartialEq)]
enum ReopenStep {
    ReadRecord,
    WriteRecord,
    RecheckPending,
    DeletePending,
}

/// Reopens a record this completion left completing, in one transaction. Another attempt
/// that took the lease over owns the record, so it is left alone.
#[derive(Debug, PartialEq)]
struct ReopenUpload {
    input: CompleteUploadInput,
    plan: Option<SealPlan>,
    reclaim_pending: bool,
    recheck_pending: bool,
    step: ReopenStep,
}

type Reopened = Result<Next<()>, CompleteUploadError>;

impl Operation for ReopenUpload {
    type Output = ();
    type Error = CompleteUploadError;

    fn first(&mut self) -> Reopened {
        self.step = ReopenStep::ReadRecord;
        Ok(Next::Call(read_row(UPLOAD_KEYSPACE, self.upload_key())))
    }

    fn next(&mut self, result: IoResult) -> Reopened {
        match self.step {
            ReopenStep::ReadRecord => self.record_read(result.value()?),
            ReopenStep::WriteRecord => {
                result.done()?;
                self.record_written()
            }
            ReopenStep::RecheckPending => self.pending_rechecked(result.values()?),
            ReopenStep::DeletePending => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl ReopenUpload {
    fn upload_key(&self) -> Key {
        self.input.upload_id.to_bytes().to_vec().into()
    }

    fn record_read(&mut self, value: Option<Value>) -> Reopened {
        let Some(value) = value else {
            return Ok(Next::Done(()));
        };
        let mut record = MultipartUpload::from_bytes(value.as_ref())?;
        if record.status != MultipartUploadStatus::Completing
            || record.completing_since_ms != Some(self.input.now_ms)
        {
            return Ok(Next::Done(()));
        }
        record.status = MultipartUploadStatus::Open;
        record.completing_since_ms = None;
        let row = (
            UPLOAD_KEYSPACE,
            self.upload_key(),
            record.to_bytes()?.into(),
        );
        self.step = ReopenStep::WriteRecord;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn record_written(&mut self) -> Reopened {
        if self.reclaim_pending {
            return self.delete_pending();
        }
        let Some(plan) = self.plan.filter(|_| self.recheck_pending) else {
            return Ok(Next::Done(()));
        };
        let mut reads = vec![
            (
                BUCKET_ENCRYPTION_KEYSPACE,
                self.input.bucket.as_bytes().to_vec().into(),
            ),
            (ABE_PENDING_KEYSPACE, self.upload_key()),
        ];
        reads.extend(abe_reads(plan.key));
        self.step = ReopenStep::RecheckPending;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Only a moved generation, parameters or epoch drop the envelope; other conflicts retry.
    fn pending_rechecked(&mut self, values: Vec<Option<Value>>) -> Reopened {
        let Some((settings, pending)) = values.split_first() else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        let moved = BucketEncryption::from_row(settings.as_deref())
            .is_ok_and(|settings| storage_current(self.plan.as_ref(), &settings).is_err());
        let fence = pending_envelope(self.plan, &keyed(pending), &self.input);
        if moved || matches!(fence, Err(AbeError::Parameters | AbeError::Epoch)) {
            return self.delete_pending();
        }
        Ok(Next::Done(()))
    }

    fn delete_pending(&mut self) -> Reopened {
        self.step = ReopenStep::DeletePending;
        let row = (ABE_PENDING_KEYSPACE, self.upload_key());
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }
}

/// Checks the pending envelope, then the parameters and epoch, as read in that order.
/// A generation without admitted parameters and envelope publishes bucket-only.
fn pending_envelope(
    plan: Option<SealPlan>,
    values: &[(Key, Option<Value>)],
    input: &CompleteUploadInput,
) -> Result<Option<ObjectEnvelope>, AbeError> {
    let plan = plan.ok_or(AbeError::Context)?;
    let [(_, pending), current @ ..] = values else {
        return Err(AbeError::Context);
    };
    if pending.is_none() && current.first().is_some_and(|(_, value)| value.is_none()) {
        return Ok(None);
    }
    let envelope = ObjectEnvelope::from_bytes(pending.as_deref().ok_or(AbeError::Stale)?)?;
    let (parameters, epoch) = parse_abe(current, plan.key)?;
    if parameters.realm_id != input.realm_id
        || parameters.node_id != input.node_id
        || envelope.context.object_key != input.key
    {
        return Err(AbeError::Context);
    }
    envelope.anchored(&parameters, epoch)?;
    Ok(Some(envelope))
}

fn validate_requested_part(
    requested: &CompleteMultipartPart,
    record: &MultipartPart,
    required_checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Result<(), CompleteUploadError> {
    if let Some(etag) = &requested.etag {
        let Some(md5) = record.location.hashes.get(HASH_MD5) else {
            return Err(CompleteUploadError::MissingPartEtag);
        };
        if hex::encode(md5) != *etag {
            return Err(CompleteUploadError::PartEtagMismatch);
        }
    }

    if let Some(algorithm) = required_checksum_algorithm
        && !requested
            .expected_checksums
            .iter()
            .any(|expected| expected.algorithm == algorithm)
    {
        return Err(CompleteUploadError::ChecksumContractMismatch);
    }

    for expected in &requested.expected_checksums {
        let Some(actual) = record.location.hashes.get(expected.algorithm.hash_key()) else {
            return Err(CompleteUploadError::MissingExpectedChecksum(
                expected.algorithm.s3_name(),
            ));
        };
        if actual != &expected.digest {
            return Err(CompleteUploadError::ChecksumMismatch(
                expected.algorithm.s3_name(),
            ));
        }
    }

    Ok(())
}

fn compute_composite_hashes(
    parts: &[MultipartPart],
) -> Result<HashMap<String, Vec<u8>>, CompleteUploadError> {
    let mut hashes = HashMap::new();
    for algorithm in [
        ChecksumAlgorithm::Md5,
        ChecksumAlgorithm::Sha1,
        ChecksumAlgorithm::Sha256,
        ChecksumAlgorithm::Crc32,
        ChecksumAlgorithm::Crc32c,
        ChecksumAlgorithm::Crc64Nvme,
    ] {
        let mut combined = Vec::new();
        for part in parts {
            let Some(digest) = part.location.hashes.get(algorithm.hash_key()) else {
                return Err(CompleteUploadError::MissingExpectedChecksum(
                    algorithm.s3_name(),
                ));
            };
            combined.extend_from_slice(digest);
        }

        let digest = composite_digest(algorithm, &combined);
        hashes.insert(algorithm.hash_key().to_string(), digest);
    }
    Ok(hashes)
}

fn composite_digest(algorithm: ChecksumAlgorithm, bytes: &[u8]) -> Vec<u8> {
    let hashes = Hasher::new_with_bytes(bytes).finalize();
    match algorithm {
        ChecksumAlgorithm::Md5 => hashes.md5.to_vec(),
        ChecksumAlgorithm::Sha1 => hashes.sha1.to_vec(),
        ChecksumAlgorithm::Sha256 => hashes.sha256.to_vec(),
        ChecksumAlgorithm::Crc32 => hashes.crc32.to_vec(),
        ChecksumAlgorithm::Crc32c => hashes.crc32c.to_vec(),
        ChecksumAlgorithm::Crc64Nvme => hashes.crc64nvme.to_vec(),
    }
}

#[cfg(test)]
#[path = "complete_tests.rs"]
mod pure_tests;
