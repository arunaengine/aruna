use aruna_core::structs::storage::vfs::{PendingCloseRecord, PublishAttempt};
use aruna_ops_data::vfs::{DrainClosesOperation, EnqueueCloseOperation};
use aruna_runner::driver::node_routing;
use tokio::sync::mpsc;
//! Changes of local bucket names: new directories, publication of dirty bytes at flush and
//! last close, rename with a prepared destination write, and delete-pending disposition.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use aruna_core::id::NodeId;
use aruna_core::stream::{BackendStream, ByteStream};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::vfs::{
    BucketScope, DirectoryWitness, FileIdentity, HandleIdentity, HandleKind, NfsStageRecord,
    StageBase,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{InstanceSummary, ReadLockCheck, VfsFailure, VfsProtocol};
use aruna_ops_data::replication::live_queue::{CompletePutInput, CompletePutOperation};
use aruna_ops_data::s3::object::head::{HeadObjectError, HeadObjectInput, HeadObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput};
use aruna_ops_data::vfs::io::{DispositionInput, ReadInput};
use aruna_ops_data::vfs::mutate::{MkdirInput, RenameInput};
use aruna_ops_data::vfs::path::{NameUse, check_component, child_key, marker_key, split_parent};
use aruna_ops_data::vfs::policy::{VfsAccess, VfsRequest};
use aruna_ops_data::vfs::publish::{CloseInput, CloseOutcome, PublishInput, Published};
use aruna_ops_data::vfs::recovery::{ReceiptInput, ReceiptOutcome};
use aruna_ops_data::vfs::{
    AuthorizeVfsOperation, InstanceTarget, LiveStageOperation, LookupInstanceOperation,
    VfsAccessContext, VfsCloseOperation, VfsDispositionOperation, VfsError, VfsMkdirOperation,
    VfsPublishOperation, VfsReadOperation, VfsReceiptOperation, VfsRenameOperation,
};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::groups::routing::{BucketRules, SnapshotOperation};
use aruna_runner::driver::{DriverContext, drive, node_routing};
use bytes::Bytes;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

use super::bodies::chunked_body;
use super::files::current_open;
use super::names::Resolution;
use super::{
    ArunaSmbBackend, FileOpen, PendingDelete, PendingMap, PublishRetry, file_info, object_kind,
    share_context, vfs_failure,
};
use crate::backend::{BackendError, FileInfo};

/// Tries of one FLUSH before a writer that keeps changing the file wins.
const FLUSH_TRIES: usize = 4;
/// First and longest pause between background retries of a transiently failed close.
const RETRY_PAUSE_MIN: Duration = Duration::from_millis(50);
const RETRY_PAUSE_MAX: Duration = Duration::from_millis(1000);

/// A pending close by bucket scope and open.
type PendingKey = (BucketScope, Ulid);

/// What one close hands to the close operation besides the open itself.
#[derive(Default)]
struct CloseParts {
    size: u64,
    stage: Option<NfsStageRecord>,
    publish: Option<(PublishInput, PutObjectConfig)>,
    marker: Option<PutObjectConfig>,
}

/// A prepared write: the destination, its lazily read body and what it replaces.
struct Prepared {
    key: String,
    body: ByteStream,
    length: u64,
    exists: bool,
    version_id: Option<Ulid>,
}

/// What a close needs of the backend, owned, so a background retry outlives a borrow of it.
pub(super) struct CloseRunner {
    driver: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: NodeId,
}

impl CloseRunner {
    /// The durable checkpoint row an NFS writer keeps for the instance, as it reads now.
    async fn live_stage(
        &self,
        open: &FileOpen,
        summary: &InstanceSummary,
    ) -> Result<Option<NfsStageRecord>, VfsError> {
        let (Some(handle_id), Some(_)) = (summary.handle_id, summary.stage_id) else {
            return Ok(None);
        };
        let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
        drive(LiveStageOperation::new(scope, handle_id), &self.driver).await
    }

    /// Closes `open` with its prepared parts; a retry whose open is gone finds the instance.
    async fn run_close(
        &self,
        open: &FileOpen,
        parts: CloseParts,
    ) -> Result<CloseOutcome, VfsError> {
        let node = (self.realm_id, self.node_id);
        let input = CloseInput {
            context: share_context(node, &open.access_key, &open.bucket, open.incarnation),
            scope: BucketScope::new(open.bucket.clone(), open.incarnation),
            open_id: open.open_id,
            publish: parts.publish,
            stage: parts.stage,
        };
        let mut close = VfsCloseOperation::new(input).with_instance(open.instance_id);
        if let Some(put) = parts.marker {
            close = close.with_parent_marker(put);
        }
        drive(close, &self.driver).await
    }

    /// The routed, quota-bounded write of `prepared` for `user` into the open's bucket.
    async fn put_config(
        &self,
        user: UserId,
        bucket: (&str, &BucketInfo),
        prepared: Prepared,
    ) -> Result<PutObjectConfig, BackendError> {
        let (name, info) = bucket;
        let internal = |error: &dyn std::fmt::Display| BackendError::Internal(error.to_string());
        let realm = drive(GetConfigOperation::new(self.realm_id), &self.driver)
            .await
            .map_err(|error| internal(&error))?;
        let rules = BucketRules::of(info);
        let snapshot = SnapshotOperation::new(&node_routing(&self.driver), info.group_id, rules);
        let routing = drive(snapshot, &self.driver)
            .await
            .map_err(|error| internal(&error))?;
        Ok(PutObjectConfig {
            user_id: user,
            group_id: info.group_id,
            realm_id: self.realm_id,
            node_id: self.node_id,
            request: PutObjectInput {
                bucket: name.to_string(),
                key: prepared.key,
                content_length: Some(prepared.length),
                body: Some(prepared.body),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: prepared.exists,
            version_source: None,
            preassigned_version_id: prepared.version_id,
            quota_ceiling: realm.quota.effective_group_ceiling(&info.group_id),
            routing,
        })
    }

    /// The zero-length marker write a final delete hands to its removal, which names the
    /// parent and writes as the disposition owner from the live instance itself.
    async fn marker_template(&self, open: &FileOpen) -> Result<PutObjectConfig, BackendError> {
        let prepared = Prepared {
            key: String::new(),
            body: BackendStream::empty(),
            length: 0,
            exists: false,
            version_id: None,
        };
        let bucket = (open.bucket.as_str(), &open.info);
        self.put_config(open.owner.user, bucket, prepared).await
    }

    /// Who asks through the share of `open`, at this moment.
    fn open_context(&self, open: &FileOpen) -> VfsAccessContext {
        let node = (self.realm_id, self.node_id);
        share_context(node, &open.access_key, &open.bucket, open.incarnation)
    }

    /// A read of the open's effective image over `version_id` as its own writer, which
    /// byte-range locks never refuse.
    fn image_read(&self, open: &FileOpen, version_id: Option<Ulid>) -> ReadInput {
        ReadInput {
            context: self.open_context(open),
            key: open.key.clone(),
            instance_id: Some(open.instance_id),
            version_id,
            offset: 0,
            length: 0,
            lock_check: ReadLockCheck::Bypass,
        }
    }

    /// The `size` bytes `input` reads, each chunk read only when the write consumes it.
    fn image(&self, input: ReadInput, size: u64) -> ByteStream {
        let driver = self.driver.clone();
        chunked_body(size, move |offset, length| {
            let (driver, mut input) = (driver.clone(), input.clone());
            input.offset = offset;
            input.length = length;
            async move {
                let read = drive(VfsReadOperation::new(input), &driver).await;
                read.map(|read| Bytes::from(read.data))
            }
        })
    }

    /// The publication of an open's dirty stage and its live checkpoint row, prepared outside
    /// the namespace permit. It fences the edit generation it read against later writes.
    async fn prepare(
        &self,
        open: &FileOpen,
        summary: &InstanceSummary,
        stage: Option<NfsStageRecord>,
    ) -> Result<(PublishInput, PutObjectConfig), BackendError> {
        let version_id = summary.base_version.or(open.version_id);
        let base = match &summary.identity {
            HandleIdentity::File(FileIdentity::Committed { life_id }) => StageBase::Committed {
                version_id: version_id.ok_or(BackendError::Busy)?,
                life_id: *life_id,
            },
            HandleIdentity::File(FileIdentity::Unpublished { token, predecessor }) => {
                StageBase::Unpublished {
                    token: *token,
                    predecessor: *predecessor,
                }
            }
            HandleIdentity::Directory(_) => return Err(BackendError::IsDirectory),
        };
        let size = summary.logical_size;
        let prepared = Prepared {
            key: summary.key.clone(),
            body: self.image(self.image_read(open, version_id), size),
            length: size,
            exists: matches!(base, StageBase::Committed { .. }),
            version_id: None,
        };
        let bucket = (open.bucket.as_str(), &open.info);
        let put = self.put_config(open.owner.user, bucket, prepared).await?;
        let input = PublishInput {
            context: self.open_context(open),
            instance_id: open.instance_id,
            key: summary.key.clone(),
            handle_id: summary.handle_id,
            base,
            replaces: false,
            stage,
            logical_size: size,
            attempt_id: Ulid::generate(),
            updates: Vec::new(),
            expected_edit: Some(summary.edit_generation),
            require_writerless: false,
        };
        Ok((input, put))
    }

    /// The ordinary post-PUT completion of the version `prior` committed for `open`.
    pub(super) fn completion_input(
        &self,
        open: &FileOpen,
        prior: &PublishRetry,
        version_id: Ulid,
    ) -> CompletePutInput {
        CompletePutInput {
            realm_id: self.realm_id,
            node_id: self.node_id,
            auth: open.auth.clone(),
            group_id: open.info.group_id,
            bucket: open.bucket.clone(),
            key: prior.key.clone(),
            version_id,
            size_bytes: prior.logical_size,
        }
    }

    /// Settles the publication attempt an earlier try of `entry` left, so a write whose
    /// outcome stayed unknown releases its attempt before another one starts. A committed
    /// attempt gets the post-PUT completion its lost close never ran.
    async fn settle_publish(&self, entry: &PendingDelete) -> Result<(), VfsError> {
        let prior = entry.publish.lock().clone();
        let Some(prior) = prior else {
            return Ok(());
        };
        let open = &entry.open;
        let receipt = ReceiptInput {
            scope: BucketScope::new(open.bucket.clone(), open.incarnation),
            attempt_id: prior.attempt_id,
            instance_id: Some(open.instance_id),
            updates: Vec::new(),
            logical_size: Some(prior.logical_size),
            expected_edit: prior.expected_edit,
        };
        let outcome = drive(VfsReceiptOperation::new(receipt), &self.driver).await?;
        if let ReceiptOutcome::Applied {
            version_id: Some(version_id),
            ..
        } = outcome
        {
            let complete =
                CompletePutOperation::new(self.completion_input(open, &prior, version_id));
            // Best effort, matching VfsPublishOperation and REST stage publish.
            let _ = drive(complete, &self.driver).await;
        }
        *entry.publish.lock() = None;
        Ok(())
    }

    /// Closes the open of `entry` again with the instance's live checkpoint row, the rebuilt
    /// publication of its dirty last writer and a fresh copy of its marker write; a pending
    /// delete is never published. Also tells whether this open still owns publication.
    async fn retry_close(&self, entry: &PendingDelete) -> Result<(CloseOutcome, bool), VfsError> {
        self.settle_publish(entry).await?;
        let open = &entry.open;
        let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
        let lookup =
            LookupInstanceOperation::new(scope, InstanceTarget::Instance(open.instance_id));
        let found = drive(lookup, &self.driver).await?;
        let mut parts = CloseParts::default();
        let mut owner = false;
        if let Some(summary) = found.filter(|summary| summary.instance_id == open.instance_id) {
            parts.stage = self.live_stage(open, &summary).await?;
            owner = open.write && summary.detached.is_none();
            if owns_publish(open, &summary) {
                let live = current_open(open, Some(&summary));
                let stage = parts.stage.clone();
                let publish = self.prepare(&live, &summary, stage).await;
                parts.publish = Some(publish.map_err(retry_prepare_error)?);
            }
        }
        let copy = |put: &PutObjectConfig| marker_copy(put, Some(BackendStream::empty()));
        let cached = entry.marker.lock().as_ref().map(copy);
        parts.marker = match cached {
            Some(put) => Some(put),
            None => {
                let put = self
                    .marker_template(open)
                    .await
                    .map_err(|error| VfsError::Unavailable(error.to_string()))?;
                *entry.marker.lock() = Some(marker_copy(&put, None));
                Some(put)
            }
        };
        // A write whose outcome stays unknown after a failure is settled by the next retry.
        *entry.publish.lock() = parts.publish.as_ref().map(retry_of);
        let outcome = self.run_close(open, parts).await?;
        *entry.publish.lock() = None;
        Ok((outcome, owner))
    }
}

/// The attempt of a prepared publication that a later retry may have to settle.
fn retry_of(publish: &(PublishInput, PutObjectConfig)) -> PublishRetry {
    let (input, _) = publish;
    PublishRetry {
        attempt_id: input.attempt_id,
        key: input.key.clone(),
        logical_size: input.logical_size,
        expected_edit: input.expected_edit,
    }
}

/// True when the close of `open` publishes the dirty bytes itself: it is the last writer,
/// with no pending delete and a name left. A full quota fails that close.
pub(super) fn owns_publish(open: &FileOpen, summary: &InstanceSummary) -> bool {
    let deleting = summary.delete_pending || open.delete_on_close;
    let last = summary.writer_count <= 1 && !deleting && summary.detached.is_none();
    open.write && summary.dirty && last
}

/// A close failure a later retry may still get past; any other one ended the close for good.
fn is_transient_close(error: &VfsError) -> bool {
    matches!(error, VfsError::Unavailable(_) | VfsError::Storage(_))
        || matches!(error, VfsError::Vfs(failure) if *failure != VfsFailure::NotFound)
}

/// A failed rebuild of a publication as a close failure; a busy or internal one may pass on
/// a later retry.
pub(super) fn retry_prepare_error(error: BackendError) -> VfsError {
    match error {
        BackendError::Internal(message) => VfsError::Unavailable(message),
        BackendError::Busy | BackendError::Sharing => {
            VfsError::Unavailable("publish preparation busy".into())
        }
        BackendError::NotFound => VfsError::NotFound,
        BackendError::IsDirectory => VfsError::IsDirectory,
        _ => VfsError::Denied,
    }
}

/// True once a retry ended the close. Dirty bytes whose own writer still owns publication
/// keep it, as does a failure a later retry may still get past.
pub(super) fn retry_done(result: Result<(CloseOutcome, bool), VfsError>) -> bool {
    match result {
        Ok((CloseOutcome::Pending, true)) => false,
        Ok(_) => true,
        Err(error) => !is_transient_close(&error),
    }
}

/// The marker write `put` with `body`, since a body stream is read only once.
fn marker_copy(put: &PutObjectConfig, body: Option<ByteStream>) -> PutObjectConfig {
    let request = &put.request;
    PutObjectConfig {
        user_id: put.user_id,
        group_id: put.group_id,
        realm_id: put.realm_id,
        node_id: put.node_id,
        request: PutObjectInput {
            bucket: request.bucket.clone(),
            key: request.key.clone(),
            content_length: request.content_length,
            body,
        },
        expected_checksums: put.expected_checksums.clone(),
        checksum_type: put.checksum_type.clone(),
        exists: put.exists,
        version_source: put.version_source.clone(),
        preassigned_version_id: put.preassigned_version_id,
        quota_ceiling: put.quota_ceiling,
        routing: put.routing.clone(),
    }
}

/// One retry of `entry`, one at a time; true once nothing is left to retry.
async fn try_pending(
    runner: &CloseRunner,
    pending: &PendingMap,
    key: &PendingKey,
    entry: &PendingDelete,
) -> bool {
    let _gate = entry.gate.lock().await;
    if !pending.lock().contains_key(key) {
        return true;
    }
    // A gone instance and a definitive refusal, which already cleared the disposition or
    // retained the checkpoint, end the retries as a finished close does.
    let done = retry_done(runner.retry_close(entry).await);
    if done {
        pending.lock().remove(key);
    }
    done
}

/// Retries one pending close with a growing pause until it ends or the backend is dropped.
async fn finish_pending(
    runner: CloseRunner,
    pending: Arc<PendingMap>,
    stop: CancellationToken,
    key: PendingKey,
    entry: Arc<PendingDelete>,
) {
    let mut pause = RETRY_PAUSE_MIN;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(pause) => {}
        }
        if try_pending(&runner, &pending, &key, &entry).await {
            return;
        }
        pause = (pause * 2).min(RETRY_PAUSE_MAX);
    }
}

fn attempt_of(publish: &(PublishInput, PutObjectConfig)) -> PublishAttempt {
    let (input, _) = publish;
    PublishAttempt {
        attempt_id: input.attempt_id,
        key: input.key.clone(),
        logical_size: input.logical_size,
        expected_edit: input.expected_edit,
    }
}

/// Streams `size` bytes via `read(offset, length)`, failing with [`VfsError::Conflict`] if any
/// chunk returns fewer bytes than requested so a changing image never publishes truncated.
pub(super) fn checked_body<R, F>(size: u64, mut read: R) -> ByteStream
where
    R: FnMut(u64, u32) -> F + Send + Sync + 'static,
    F: std::future::Future<Output = Result<Bytes, VfsError>> + Send + 'static,
{
    chunked_body(size, CHUNK_BYTES, move |offset, length| {
        let future = read(offset, length);
        async move {
            let chunk = future.await?;
            if chunk.len() != length as usize {
                return Err(VfsError::Conflict);
            }
            Ok(Some(chunk))
        }
    })
}

/// Result of closing one bucket open, distinguishing committed durable handoff from a failed
/// handoff where the backend must retain handle ownership for client retry.
pub(super) enum CloseHandoff {
    Finished(FileInfo),
    HandedOff(BackendError),
    Retained(BackendError),
}

impl CloseHandoff {
    pub(super) fn releases_handle(&self) -> bool {
        !matches!(self, Self::Retained(_))
    }

    pub(super) fn into_result(self) -> Result<FileInfo, BackendError> {
        match self {
            Self::Finished(info) => Ok(info),
            Self::HandedOff(error) | Self::Retained(error) => Err(error),
        }
    }
}

impl ArunaSmbBackend {
    pub(super) fn close_runner(&self) -> CloseRunner {
        CloseRunner {
            driver: Arc::clone(&self.driver),
            realm_id: self.realm_id,
            node_id: self.node_id,
        }
    }

    /// Durably enqueues a transiently failed close (sealing any dirty volatile overlay first) so
    /// the `DrainVfsCloses` timer finishes it even across process restarts.
    pub(super) async fn queue_pending(
        &self,
        open: FileOpen,
        prior: Option<PublishAttempt>,
    ) -> Result<(), BackendError> {
        let now_ms = aruna_clock::unix_timestamp_millis();
        let record = PendingCloseRecord {
            scope: BucketScope::new(open.bucket, open.incarnation),
            open_id: open.open_id,
            instance_id: open.instance_id,
            boot_generation: 0,
            identity: open.identity,
            key: open.key,
            kind: open.kind,
            access_key: open.access_key,
            write: open.write,
            delete_on_close: open.delete_on_close,
            delete_pending: false,
            disposition_owner: None,
            version_id: open.version_id,
            owner_user: open.owner.user,
            auth: open.auth,
            group_id: open.info.group_id,
            sealed_checkpoint: None,
            prior_publish: prior,
            attempts: 0,
            next_at_ms: now_ms,
            generation: 0,
            lease_until_ms: 0,
        };
        let bucket = record.scope.bucket.clone();
        let open_id = record.open_id;
        let instance_id = record.instance_id;
        let enqueue = EnqueueCloseOperation::new((self.node_id, self.realm_id), record, now_ms);
        if let Err(error) = drive(enqueue, &self.driver).await {
            tracing::error!(
                %bucket,
                %open_id,
                instance_id,
                error = %error,
                "Failed to enqueue durable pending SMB close"
            );
            return Err(vfs_failure(error));
        }
        Ok(())
    }

    /// Retries every pending close in `scope` now; true when one ended, so a refused open may
    /// try again.
    pub(super) async fn drain_pending(&self, scope: &BucketScope) -> bool {
        let now_ms = aruna_clock::unix_timestamp_millis();
        let drain = DrainClosesOperation::for_scope(
            scope.clone(),
            now_ms,
            (self.node_id, self.realm_id),
            node_routing(&self.driver),
        );
        match drive(drain, &self.driver).await {
            Ok(outcome) => outcome.ended,
            Err(error) => {
                warn!(error = %error, "Failed to drain durable pending SMB closes");
                false
            }
        }
    }

    /// The routed, quota-bounded write of `prepared` for `user` into the open's bucket.
    async fn put_config(
        &self,
        user: UserId,
        bucket: (&str, &BucketInfo),
        prepared: Prepared,
    ) -> Result<PutObjectConfig, BackendError> {
        let (name, info) = bucket;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id: self.realm_id,
            node_id: self.node_id,
            user_id: user,
            bucket: name.to_string(),
            key: prepared.key,
            content_length: prepared.length,
            exists: prepared.exists,
            preassigned_version_id: prepared.version_id,
            routing: node_routing(&self.driver),
        })
        .with_bucket(info.clone());
        let out = drive(prepare, &self.driver)
            .await
            .map_err(|error| BackendError::Internal(error.to_string()))?;
        Ok(out.into_config(Some(prepared.body)))
    }

    /// The zero-length marker write a final delete hands to its removal, which names the parent
    /// and writes as the disposition owner from the live instance itself.
    async fn marker_template(&self, open: &FileOpen) -> Result<PutObjectConfig, BackendError> {
        let prepared = Prepared {
            key: String::new(),
            body: BackendStream::empty(),
            length: 0,
            exists: false,
            version_id: None,
        };
        self.put_config(
            open.owner.user,
            (open.bucket.as_str(), &open.info),
            prepared,
        )
        .await
    }

    /// The durable checkpoint row an NFS writer keeps for the instance, as it reads now.
    async fn live_stage(
        &self,
        open: &FileOpen,
        summary: &InstanceSummary,
    ) -> Result<Option<NfsStageRecord>, BackendError> {
        let (Some(handle_id), Some(_)) = (summary.handle_id, summary.stage_id) else {
            return Ok(None);
        };
        let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
        drive(LiveStageOperation::new(scope, handle_id), &self.driver)
            .await
            .map_err(vfs_failure)
    }

    /// A read of the open's effective image over `version_id` as its own writer, which
    /// byte-range locks never refuse.
    fn image_read(&self, open: &FileOpen, version_id: Option<Ulid>) -> ReadInput {
        ReadInput {
            context: self.open_context(open),
            key: open.key.clone(),
            instance_id: Some(open.instance_id),
            version_id,
            offset: 0,
            length: 0,
            lock_check: ReadLockCheck::Bypass,
        }
    }

    /// The `size` bytes `input` reads, each chunk read only when the write consumes it.
    fn image(&self, input: ReadInput, size: u64) -> ByteStream {
        let driver = self.driver.clone();
        checked_body(size, move |offset, length| {
            let (driver, mut input) = (driver.clone(), input.clone());
            input.offset = offset;
            input.length = length;
            async move {
                let read = drive(VfsReadOperation::new(input), &driver).await;
                read.map(|read| Bytes::from(read.data))
            }
        })
    }

    /// Closes `open` with its prepared parts; a retry whose open is gone finds the instance.
    async fn run_close(
        &self,
        open: &FileOpen,
        parts: CloseParts,
    ) -> Result<CloseOutcome, VfsError> {
        let node = (self.realm_id, self.node_id);
        let input = CloseInput {
            context: share_context(node, &open.access_key, &open.bucket, open.incarnation),
            scope: BucketScope::new(open.bucket.clone(), open.incarnation),
            open_id: open.open_id,
            publish: parts.publish,
            stage: parts.stage,
        };
        let mut close = VfsCloseOperation::new(input)
            .with_instance(open.instance_id)
            .with_keep_delete();
        if let Some(put) = parts.marker {
            close = close.with_parent_marker(put);
        }
        drive(close, &self.driver).await
    }

    /// The exact committed version `version_id` of `key`, else its head, with its length.
    async fn committed_base(
        &self,
        open: &FileOpen,
        version_id: Option<Ulid>,
    ) -> Result<(Ulid, u64), BackendError> {
        let input = HeadObjectInput {
            bucket: open.bucket.clone(),
            key: open.key.clone(),
            version_id,
        };
        let head = match drive(HeadObjectOperation::new(input), &self.driver).await {
            Ok(head) => head,
            Err(HeadObjectError::NoSuchKey | HeadObjectError::NoSuchVersion) => {
                return Err(BackendError::NotFound);
            }
            Err(error) => return Err(BackendError::Internal(error.to_string())),
        };
        let size = head
            .location
            .as_ref()
            .map_or(0, |location| location.blob_size);
        let version_id = version_id
            .or(head.version_id)
            .ok_or(BackendError::NotFound)?;
        Ok((version_id, size))
    }

    /// Creates the marker `d/` of a new directory as the caller's own write.
    pub(super) async fn make_directory(
        &self,
        context: &VfsAccessContext,
        key: &str,
    ) -> Result<(), BackendError> {
        let (bucket, _) = context.bucket_scope().ok_or(BackendError::Denied)?;
        let marker = marker_key(key);
        let mut request = VfsRequest::new(VfsAccess::Put, bucket, Some(&marker));
        request.length = Some(0);
        let check = AuthorizeVfsOperation::new(context.clone(), request);
        let grant = drive(check, &self.driver).await.map_err(vfs_failure)?;
        let prepared = Prepared {
            key: marker,
            body: BackendStream::empty(),
            length: 0,
            exists: false,
            version_id: None,
        };
        let put = self
            .put_config(grant.owner, (bucket, &grant.bucket), prepared)
            .await?;
        let input = MkdirInput {
            context: context.clone(),
            key: key.to_string(),
            put,
        };
        drive(VfsMkdirOperation::new(input), &self.driver)
            .await
            .map_err(vfs_failure)?;
        Ok(())
    }

    /// The publication of an open's dirty stage and its live checkpoint row, prepared outside
    /// the namespace permit. It fences the edit generation it read against later writes.
    async fn prepare(
        &self,
        open: &FileOpen,
        summary: &InstanceSummary,
        stage: Option<NfsStageRecord>,
    ) -> Result<(PublishInput, PutObjectConfig), BackendError> {
        let version_id = summary.base_version.or(open.version_id);
        let base = match &summary.identity {
            HandleIdentity::File(FileIdentity::Committed { life_id }) => StageBase::Committed {
                version_id: version_id.ok_or(BackendError::Busy)?,
                life_id: *life_id,
            },
            HandleIdentity::File(FileIdentity::Unpublished { token, predecessor }) => {
                StageBase::Unpublished {
                    token: *token,
                    predecessor: *predecessor,
                }
            }
            HandleIdentity::Directory(_) => return Err(BackendError::IsDirectory),
        };
        let size = summary.logical_size;
        let prepared = Prepared {
            key: summary.key.clone(),
            body: self.image(self.image_read(open, version_id), size),
            length: size,
            exists: matches!(base, StageBase::Committed { .. }),
            version_id: None,
        };
        let bucket = (open.bucket.as_str(), &open.info);
        let put = self.put_config(open.owner.user, bucket, prepared).await?;
        let input = PublishInput {
            context: self.open_context(open),
            instance_id: open.instance_id,
            key: summary.key.clone(),
            handle_id: summary.handle_id,
            base,
            replaces: false,
            stage,
            logical_size: size,
            attempt_id: Ulid::generate(),
            updates: Vec::new(),
            expected_edit: Some(summary.edit_generation),
            require_writerless: false,
        };
        Ok((input, put))
    }

    /// Every open of the instance continues from the published version.
    fn published(&self, open: &FileOpen, published: &Published) {
        let (version_id, life_id) = (published.version_id, published.life_id);
        self.update_opens(&open.bucket, open.instance_id, |other| {
            other.version_id = Some(version_id);
            if let Some(life_id) = life_id {
                other.identity = HandleIdentity::File(FileIdentity::Committed { life_id });
            }
        });
    }

    /// Publishes dirty bytes as one new version; a clean stage creates none.
    pub(super) async fn flush_file(&self, open: &FileOpen) -> Result<(), BackendError> {
        if open.kind == HandleKind::Directory || !open.write {
            return Ok(());
        }
        for _ in 0..FLUSH_TRIES {
            let summary = self.summary(open).await?.ok_or(BackendError::NotFound)?;
            // A detached instance has no name left to publish to.
            if !summary.dirty || summary.detached.is_some() {
                return Ok(());
            }
            let live = current_open(open, Some(&summary));
            let stage = self.live_stage(&live, &summary).await?;
            let (input, put) = self.prepare(&live, &summary, stage).await?;
            let publish = VfsPublishOperation::new(input, put);
            match drive(publish, &self.driver).await {
                Ok(published) => {
                    self.published(open, &published);
                    return Ok(());
                }
                // Another write moved the file on while this one was prepared; read it again.
                Err(VfsError::Conflict) => {}
                Err(error) => return Err(vfs_failure(error)),
            }
        }
        Err(BackendError::Sharing)
    }

    /// The zero-length marker write that keeps the parent of `key` when a final delete removes
    /// its last child, written as `user`; `None` at the share root.
    async fn parent_marker(
        &self,
        open: &FileOpen,
        key: &str,
        user: UserId,
    ) -> Result<Option<PutObjectConfig>, BackendError> {
        let (parent, _) = split_parent(key).ok_or(BackendError::Invalid)?;
        if parent.is_empty() {
            return Ok(None);
        }
        let prepared = Prepared {
            key: marker_key(parent),
            body: BackendStream::empty(),
            length: 0,
            exists: false,
            version_id: None,
        };
        let bucket = (open.bucket.as_str(), &open.info);
        Ok(Some(self.put_config(user, bucket, prepared).await?))
    }

    /// What one close brings: the shared durable stage and the publication of the last dirty
    /// writer, each read from the live instance. The close itself turns FILE_DELETE_ON_CLOSE
    /// into delete-pending owned by this open.
    async fn close_parts(
        &self,
        open: &FileOpen,
        summary: &InstanceSummary,
        parts: &mut CloseParts,
    ) -> Result<(), BackendError> {
        parts.stage = self.live_stage(open, summary).await?;
        if owns_publish(open.write, open.delete_on_close, summary) {
            let stage = parts.stage.clone();
            parts.publish = Some(self.prepare(open, summary, stage).await?);
        }
        Ok(())
    }

    /// Closes one open. The last dirty writer brings its prepared publication; a pending
    /// delete is completed inside the close as its disposition owner. Retains handle ownership
    /// if a required durable handoff itself fails to commit.
    pub(super) async fn close_file(&self, open: FileOpen) -> CloseHandoff {
        let mut parts = CloseParts::default();
        let mut failure = None;
        let mut time = open.version_id;
        let mut detached = false;
        match self.summary(&open).await {
            Ok(Some(summary)) => {
                parts.size = summary.logical_size;
                time = summary.base_version.or(time);
                detached = summary.detached.is_some();
                let live = current_open(&open, Some(&summary));
                failure = self.close_parts(&live, &summary, &mut parts).await.err();
            }
            Ok(None) => {}
            Err(error) => failure = Some(error),
        }
        let publish = parts.publish.as_ref().map(attempt_of);
        // Enqueue durable retry if the marker template fails so a final delete never lacks it.
        let put = match self.marker_template(&open).await {
            Ok(put) => put,
            Err(error) => {
                return match self.queue_pending(open, None).await {
                    Ok(()) => CloseHandoff::HandedOff(error),
                    Err(handoff) => CloseHandoff::Retained(handoff),
                };
            }
        };
        parts.marker = Some(put);
        let size = parts.size;
        let (opened_ms, kind) = (open.opened_ms, object_kind(open.kind));
        let outcome = match self.run_close(&open, parts).await {
            Ok(outcome) => outcome,
            Err(error) => {
                if is_transient_close(&error) {
                    return match self.queue_pending(open, publish).await {
                        Ok(()) => CloseHandoff::HandedOff(vfs_failure(error)),
                        Err(handoff) => CloseHandoff::Retained(handoff),
                    };
                }
                return CloseHandoff::HandedOff(vfs_failure(error));
            }
        };
        match (outcome, open.delete_on_close) {
            (CloseOutcome::Published(published), _) => {
                self.published(&open, &published);
                time = Some(published.version_id);
            }
            (CloseOutcome::Closed | CloseOutcome::Deleted | CloseOutcome::Discarded, _) => {}
            // Persist deferred delete obligations before acknowledging a foreground SMB close.
            (CloseOutcome::DeleteDeferred, _) | (CloseOutcome::Pending, true) => {
                if let Err(handoff) = self.queue_pending(open, None).await {
                    return CloseHandoff::Retained(handoff);
                }
                if let Some(cause) = failure {
                    return CloseHandoff::HandedOff(cause);
                }
                let time = time.map_or(opened_ms, |id| id.timestamp_ms());
                return CloseHandoff::Finished(file_info(kind, size, time, false));
            }
            (CloseOutcome::RetainedPending(_), _) => {
                return match self.queue_pending(open, None).await {
                    Ok(()) => CloseHandoff::HandedOff(BackendError::Denied),
                    Err(handoff) => CloseHandoff::Retained(handoff),
                };
            }
            // A detached instance has no name left to publish to; a read-only open leaves
            // publication (and any scheduled quota retry) to its writer.
            (CloseOutcome::Pending, false) if detached || !open.write => {}
            (CloseOutcome::QuotaBlocked, _) => {
                return CloseHandoff::HandedOff(BackendError::DiskFull);
            }
            (CloseOutcome::Retained(_), _) => return CloseHandoff::HandedOff(BackendError::Denied),
            // Enqueue durable retry so dirty bytes publish even across restarts.
            (CloseOutcome::Pending, false) => {
                let unpublished = BackendError::Internal("dirty bytes stay unpublished".into());
                let cause = failure.unwrap_or(unpublished);
                return match self.queue_pending(open, None).await {
                    Ok(()) => CloseHandoff::HandedOff(cause),
                    Err(handoff) => CloseHandoff::Retained(handoff),
                };
            }
        }
        let time = time.map_or(open.opened_ms, |id| id.timestamp_ms());
        CloseHandoff::Finished(file_info(object_kind(open.kind), size, time, false))
    }

    /// Renames the open object, keeping the open. A same-parent case change keeps the new
    /// spelling; a committed file, an unpublished file replacing a live name, or a marker
    /// moves with a prepared destination write.
    pub(super) async fn rename_file(
        &self,
        open: &FileOpen,
        target: &str,
        replace: bool,
    ) -> Result<(), BackendError> {
        // Pin the source as it lives now; a changed life refuses the whole move.
        let (open, summary) = self.current(open).await?;
        let summary = summary.ok_or(BackendError::NotFound)?;
        // A detached object has no name left to move.
        if summary.detached.is_some() {
            return Err(BackendError::NotFound);
        }
        let open = &open;
        let context = self.open_context(open);
        let (parent, name) = split_parent(target).ok_or(BackendError::Invalid)?;
        check_component(name, VfsProtocol::Smb, NameUse::Create, parent.is_empty())
            .map_err(vfs_failure)?;
        let (source_parent, _) = split_parent(&open.key).ok_or(BackendError::Invalid)?;
        let (to, exists) = match self.resolve(&context, target).await? {
            Resolution::Found(found) if found.key == open.key => {
                (child_key(source_parent, name), false)
            }
            Resolution::Found(found) => (found.key, true),
            Resolution::Missing(key) => (key, false),
        };
        if to == open.key {
            let delete = VfsRequest::new(VfsAccess::Delete, &open.bucket, Some(&open.key));
            return match self.allows(&context, delete).await? {
                true => Ok(()),
                false => Err(BackendError::Denied),
            };
        }
        let attempt_id = Ulid::generate();
        let committed = matches!(
            summary.identity,
            HandleIdentity::File(FileIdentity::Committed { .. })
        );
        // An unpublished file over a live name publishes its image at the destination.
        let unpublished = matches!(
            summary.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        );
        let replaces = unpublished && exists && replace;
        // A committed file moves as its exact base version, which also fences the source
        // delete; its unflushed overlay stays staged on the instance and is not copied.
        let copied = match committed {
            true => {
                let version_id = summary.base_version.or(open.version_id);
                Some(self.committed_base(open, version_id).await?)
            }
            false => None,
        };
        let input = RenameInput {
            context,
            from: open.key.clone(),
            to: to.clone(),
            kind: open.kind,
            identity: summary.identity.clone(),
            handle_id: summary.handle_id,
            instance_id: Some(open.instance_id),
            replace,
            attempt_id,
            stage: self.live_stage(open, &summary).await?,
            source_version: copied.map(|(version_id, _)| version_id),
        };
        let moved = match (&summary.identity, copied) {
            (HandleIdentity::File(_), Some((version_id, size))) => {
                let mut read = self.image_read(open, Some(version_id));
                read.instance_id = None;
                Some(Prepared {
                    key: to.clone(),
                    body: self.image(read, size),
                    length: size,
                    exists,
                    version_id: Some(attempt_id),
                })
            }
            (HandleIdentity::File(_), None) if replaces => Some(Prepared {
                key: to.clone(),
                body: self.image(self.image_read(open, None), summary.logical_size),
                length: summary.logical_size,
                exists,
                version_id: Some(attempt_id),
            }),
            (HandleIdentity::Directory(DirectoryWitness::Marker { .. }), _) => Some(Prepared {
                key: marker_key(&to),
                body: BackendStream::empty(),
                length: 0,
                exists: false,
                version_id: Some(attempt_id),
            }),
            _ => None,
        };
        let bucket = (open.bucket.as_str(), &open.info);
        let mut rename = match moved {
            Some(prepared) => {
                let put = self.put_config(open.owner.user, bucket, prepared).await?;
                VfsRenameOperation::new(input).with_destination_put(put)
            }
            None => VfsRenameOperation::new(input),
        };
        // A move out of an implicit directory keeps it with its own marker, if still needed.
        let (target_parent, _) = split_parent(&to).ok_or(BackendError::Invalid)?;
        if target_parent != source_parent
            && let Some(put) = self.parent_marker(open, &open.key, open.owner.user).await?
        {
            rename = rename.with_parent_marker(put);
        }
        drive(rename, &self.driver).await.map_err(vfs_failure)?;
        // The file instance at the destination tells its live identity and base version.
        let found = match open.kind {
            HandleKind::File => self.summary(open).await.ok().flatten(),
            HandleKind::Directory => None,
        };
        let identity = found.as_ref().map(|found| found.identity.clone());
        let published = committed
            || matches!(
                identity,
                Some(HandleIdentity::File(FileIdentity::Committed { .. }))
            );
        let base = found.and_then(|found| found.base_version);
        let version_id = base.or(published.then_some(attempt_id));
        self.update_opens(&open.bucket, open.instance_id, |other| {
            other.key = to.clone();
            if version_id.is_some() {
                other.version_id = version_id;
            }
            if let Some(identity) = &identity {
                other.identity = identity.clone();
            }
        });
        Ok(())
    }

    /// Sets or clears delete-pending on the shared link, owned by this open's credential.
    pub(super) async fn dispose_file(
        &self,
        open: &FileOpen,
        delete: bool,
    ) -> Result<(), BackendError> {
        let (open, _) = self.current(open).await?;
        let input = DispositionInput {
            context: self.open_context(&open),
            key: open.key.clone(),
            kind: open.kind,
            instance_id: open.instance_id,
            open_id: open.open_id,
            pending: delete,
            owner: Some(open.owner.clone()),
        };
        drive(VfsDispositionOperation::new(input), &self.driver)
            .await
            .map_err(vfs_failure)
    }
}
