//! Defines device folder sync records: folder mode, state and per-file sync bookkeeping.
//! Sync only adds copies or replaces an unchanged base; other local bytes need the owner.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::structs::execution::offered_directory::FileStat;
use crate::structs::storage::replication::VersionedObjectArn;
use crate::types::GroupId;
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

/// Remote heads one listing page may carry.
pub const MAX_SYNC_PAGE: usize = 256;

/// Version metadata tag naming the device version a realm object was pulled
/// from. It makes a replayed pull idempotent instead of a second version.
pub const SYNC_VERSION_TAG: &str = "aruna-sync-source-version";

/// Version metadata tag naming the device a pulled realm version came from. The realm keeps
/// only the device; which local file it was stays on that device.
pub const ORIGIN_DEVICE_TAG: &str = "aruna-engine.org/origin-device";

/// Directory a folder's move-aside puts files into, relative to the root.
pub const SYNC_TRASH_DIR: &str = ".aruna/trash";

/// Which directions a folder syncs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FolderMode {
    /// The device publishes its files and never writes to disk.
    UploadOnly,
    TwoWay,
    /// The device takes the realm's files and never publishes; local edits stay local.
    DownloadOnly,
}

/// Whether a folder currently reconciles.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FolderState {
    Active,
    Paused,
    /// The owner unbound it and the cleanup has not finished. The row is the
    /// durable handle on that cleanup, so it is the last thing removed and a
    /// retry after a crash resumes instead of finding nothing.
    Deleting,
    Error {
        reason: String,
    },
    /// Admitted and recorded before the realm bucket is confirmed. The row reserves the root and
    /// survives a crash; the next folder pass finishes the binding or drops a refused one.
    Binding {
        create_bucket: bool,
    },
}

/// The realm side of a binding: one bucket prefix on one named realm node.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteBinding {
    pub node_id: NodeId,
    pub bucket: String,
    /// Key prefix inside the bucket. Empty binds the whole bucket.
    pub prefix: String,
}

impl RemoteBinding {
    /// The realm key one relative path maps to.
    pub fn remote_key(&self, relative: &str) -> String {
        match self.prefix.is_empty() {
            true => relative.to_string(),
            false => format!("{}/{relative}", self.prefix.trim_end_matches('/')),
        }
    }

    /// The relative path one realm key maps back to, or `None` when the key is
    /// outside the bound prefix.
    pub fn relative_path(&self, key: &str) -> Option<String> {
        if self.prefix.is_empty() {
            return Some(key.to_string());
        }
        let prefix = format!("{}/", self.prefix.trim_end_matches('/'));
        key.strip_prefix(&prefix).map(ToOwned::to_owned)
    }
}

/// One local directory bound to a realm bucket prefix. The record is
/// device-local: the root path is the one detail about the owner's machine that
/// must never leave it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncedFolder {
    pub folder_id: Ulid,
    /// Root as the owner registered it; every access re-resolves it.
    pub root: String,
    /// Device-local bucket the folder's files are observed as.
    pub local_bucket: String,
    pub group_id: GroupId,
    pub remote: RemoteBinding,
    pub mode: FolderMode,
    /// Whether a local delete becomes a realm delete marker.
    pub propagate_deletes: bool,
    pub state: FolderState,
    pub created_by: UserId,
    pub created_at_ms: u64,
    pub last_reconcile_ms: Option<u64>,
    pub last_error: Option<String>,
    #[serde(rename = "last_error_at_ms")]
    pub last_error_ms: Option<u64>,
    pub observed_files: u64,
    /// Where the next pass resumes listing the realm heads. A folder larger
    /// than one pass converges over several, and a pass never decides about
    /// keys it did not list.
    pub list_cursor: Option<SyncListCursor>,
}

impl SyncedFolder {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }

    pub fn policy(&self) -> SyncPolicy {
        SyncPolicy {
            mode: self.mode,
            propagate_deletes: self.propagate_deletes,
        }
    }
}

/// The folder settings one decision depends on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SyncPolicy {
    pub mode: FolderMode,
    pub propagate_deletes: bool,
}

/// Why a file may not be replaced automatically.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplaceReason {
    /// No base was ever recorded for this path.
    BaseUnknown,
    /// The local bytes no longer equal the recorded base.
    LocalModified,
}

/// What the sync currently knows about one entry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum EntryState {
    InSync,
    LocalNew,
    LocalChanged,
    RemoteNew,
    RemoteChanged,
    /// Both sides moved: the local bytes stay, the remote version landed beside
    /// them and the owner still has to review.
    Conflict {
        remote_version: Ulid,
        conflicted_copy: String,
    },
    /// The remote version may replace the local file only through an explicit
    /// owner action. The incoming bytes still landed beside the file when the
    /// sync could add them.
    PendingReplace {
        reason: ReplaceReason,
        remote_version: Ulid,
        conflicted_copy: Option<String>,
    },
    /// The realm deleted the object. The file is kept and reported.
    RemoteDeleted {
        remote_version: Ulid,
    },
    LocalDeleted,
    Error {
        reason: String,
    },
}

impl EntryState {
    /// Whether the entry waits for an explicit owner decision.
    pub fn is_pending(&self) -> bool {
        matches!(
            self,
            EntryState::Conflict { .. }
                | EntryState::PendingReplace { .. }
                | EntryState::RemoteDeleted { .. }
        )
    }

    /// Stable name the API and the UI filter entries by.
    pub fn name(&self) -> &'static str {
        match self {
            EntryState::InSync => "in_sync",
            EntryState::LocalNew => "local_new",
            EntryState::LocalChanged => "local_changed",
            EntryState::RemoteNew => "remote_new",
            EntryState::RemoteChanged => "remote_changed",
            EntryState::Conflict { .. } => "conflict",
            EntryState::PendingReplace { .. } => "pending_replace",
            EntryState::RemoteDeleted { .. } => "remote_deleted",
            EntryState::LocalDeleted => "local_deleted",
            EntryState::Error { .. } => "error",
        }
    }
}

/// Bytes a realm version was actually acknowledged for. This is the only
/// evidence that may authorise replacing a file: an entry the realm never
/// confirmed has none, and nothing about it is ever guessed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncedBytes {
    pub fingerprint: String,
    pub blake3: [u8; 32],
    pub size: u64,
    pub remote_version_id: Ulid,
}

impl SyncedBytes {
    /// Whether the file on disk still carries exactly these bytes. Both the
    /// weak fingerprint and the strong hash must match: this is the only
    /// condition under which the sync may overwrite a file.
    pub fn matches(&self, local: &Observed) -> bool {
        self.fingerprint == local.fingerprint && local.blake3 == Some(self.blake3)
    }

    /// The guard a guarded replace of this entry must carry.
    pub fn guard(&self) -> WriteGuard {
        WriteGuard::MatchesBase {
            fingerprint: self.fingerprint.clone(),
            blake3: self.blake3,
        }
    }
}

/// What the sync recorded about one path. It is the merge base every LB1
/// decision is taken against.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncBase {
    /// Present only once a realm version acknowledged these exact bytes. An
    /// entry without it has no base and is never replaced automatically.
    pub synced: Option<SyncedBytes>,
    /// Device-local observation version the base was taken from.
    pub local_version_id: Option<Ulid>,
    pub synced_at_ms: u64,
    pub entry: EntryState,
    /// What both sides looked like when the entry became pending, so a later
    /// pass repeats neither the conflicted copy nor the report while the owner
    /// has not answered.
    pub pending_at: Option<PendingMark>,
    /// The last observation of each side, for reporting. An explicit action
    /// echoes the local side back as the bytes it was taken on.
    pub local: Option<EntrySide>,
    pub remote: Option<EntrySide>,
}

/// The observation a pending entry was recorded against.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PendingMark {
    pub fingerprint: Option<String>,
    pub remote_version: Option<Ulid>,
}

impl SyncBase {
    /// Whether the entry is still waiting on the same values it was reported
    /// for. A changed file or a newer realm version reopens the decision.
    pub fn holds_pending(&self, local: Option<&Observed>, remote: Option<&RemoteHead>) -> bool {
        let Some(mark) = self.pending_at.as_ref() else {
            return false;
        };
        mark.fingerprint.as_deref() == local.map(|local| local.fingerprint.as_str())
            && mark.remote_version == remote.map(|remote| remote.version_id)
    }
}

impl SyncBase {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// One file as the device currently observes it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Observed {
    pub fingerprint: String,
    pub size: u64,
    /// Strong hash of exactly these bytes, when the device has computed one.
    /// An absent hash can never satisfy a base match.
    pub blake3: Option<[u8; 32]>,
    pub modified_at_ms: Option<u64>,
    pub version_id: Option<Ulid>,
    /// The stat the fingerprint was built from. It decides whether the
    /// observation is settled enough to stand in for reading the file.
    pub stat: Option<FileStat>,
}

/// One side of an entry as it was last seen. It is reporting only: a guard is
/// built from the synced base, never from a side.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EntrySide {
    pub size: u64,
    pub modified_at_ms: Option<u64>,
    pub fingerprint: Option<String>,
    pub blake3: Option<[u8; 32]>,
    pub version_id: Option<Ulid>,
}

impl EntrySide {
    pub fn from_local(local: &Observed) -> Self {
        Self {
            size: local.size,
            modified_at_ms: local.modified_at_ms,
            fingerprint: Some(local.fingerprint.clone()),
            blake3: local.blake3,
            version_id: local.version_id,
        }
    }

    pub fn from_remote(remote: &RemoteHead) -> Self {
        Self {
            size: remote.size,
            modified_at_ms: remote.modified_at_ms,
            fingerprint: None,
            blake3: remote.blake3,
            version_id: Some(remote.version_id),
        }
    }
}

/// One current realm head inside the bound prefix.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteHead {
    /// Path relative to the folder root.
    pub relative: String,
    pub version_id: Ulid,
    pub size: u64,
    pub blake3: Option<[u8; 32]>,
    pub modified_at_ms: Option<u64>,
    pub deleted: bool,
}

/// Condition the adapter re-verifies immediately before it renames a file into
/// place. It repeats the operation's decision on purpose: the file may change
/// between the decision and the write.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WriteGuard {
    /// The target must not exist. Nothing is ever replaced.
    MustNotExist,
    /// The target must still carry exactly these bytes.
    MatchesBase {
        fingerprint: String,
        blake3: [u8; 32],
    },
}

/// What the automatic reconciliation does with one entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SyncAction {
    /// Both sides already agree.
    Nothing,
    /// Record the observed bytes as the base; neither side is touched.
    AdoptBase,
    /// Publish the local version to the realm.
    Upload { deleted: bool },
    /// Write the remote version to disk under `guard`.
    Materialize {
        remote_version: Ulid,
        guard: WriteGuard,
    },
    /// Keep the local bytes and add the remote version beside them. `upload`
    /// also publishes the local bytes as a new realm version.
    ConflictCopy { remote_version: Ulid, upload: bool },
    /// Preserve and report; only an explicit owner action changes this entry.
    Report(EntryState),
    /// Neither side holds the entry any more: drop the base row.
    Forget,
}

/// Whether a scan of a folder answers a file under this name: every part is a plain name and none
/// is the directory that the folder keeps its own files in.
pub fn scannable(relative: &str) -> bool {
    let own = SYNC_TRASH_DIR.split('/').next();
    (relative.split('/')).all(|part| !matches!(part, "" | "." | "..") && Some(part) != own)
}

/// The one place LB1 is decided. It is pure, total and takes no I/O: the
/// adapter's guard repeats the same rule when it renames.
pub fn decide(
    policy: SyncPolicy,
    local: Option<&Observed>,
    base: Option<&SyncBase>,
    remote: Option<&RemoteHead>,
) -> SyncAction {
    let remote = remote.filter(|head| !head.deleted);
    match policy.mode {
        FolderMode::UploadOnly => decide_upload(policy, local, base),
        FolderMode::TwoWay => decide_two_way(policy, local, base, remote),
        FolderMode::DownloadOnly => decide_download(policy, local, base, remote),
    }
}

/// A download-only folder decides like a two-way one that never publishes: a
/// local change or deletion stays local, and a remote change beside it becomes a sibling.
fn decide_download(
    policy: SyncPolicy,
    local: Option<&Observed>,
    base: Option<&SyncBase>,
    remote: Option<&RemoteHead>,
) -> SyncAction {
    let policy = SyncPolicy {
        propagate_deletes: false,
        ..policy
    };
    match decide_two_way(policy, local, base, remote) {
        SyncAction::Upload { .. } => SyncAction::Nothing,
        SyncAction::ConflictCopy { remote_version, .. } => SyncAction::ConflictCopy {
            remote_version,
            upload: false,
        },
        action => action,
    }
}

/// An upload-only folder never writes to disk, so the realm side cannot decide
/// anything: the device publishes what it observes.
fn decide_upload(
    policy: SyncPolicy,
    local: Option<&Observed>,
    base: Option<&SyncBase>,
) -> SyncAction {
    let synced = base.and_then(|base| base.synced.as_ref());
    match (local, synced) {
        (Some(local), Some(synced)) if synced.matches(local) => SyncAction::Nothing,
        (Some(_), _) => SyncAction::Upload { deleted: false },
        (None, Some(_)) if policy.propagate_deletes => SyncAction::Upload { deleted: true },
        (None, Some(_)) => SyncAction::Report(EntryState::LocalDeleted),
        (None, None) => SyncAction::Nothing,
    }
}

fn decide_two_way(
    policy: SyncPolicy,
    local: Option<&Observed>,
    base: Option<&SyncBase>,
    remote: Option<&RemoteHead>,
) -> SyncAction {
    // A row the realm never acknowledged carries no base at all, so it decides
    // exactly like a path this device has never synced.
    let synced = base.and_then(|base| base.synced.as_ref());
    match (local, synced, remote) {
        (None, None, None) => SyncAction::Nothing,
        (None, Some(_), None) => SyncAction::Forget,
        // Nothing on disk: adding the remote file loses nothing, and the guard
        // still refuses if something appeared in the meantime.
        (None, Some(synced), Some(remote)) if synced.remote_version_id == remote.version_id => {
            decide_gone(policy)
        }
        (None, _, Some(remote)) => SyncAction::Materialize {
            remote_version: remote.version_id,
            guard: WriteGuard::MustNotExist,
        },
        (Some(_), None, None) => SyncAction::Upload { deleted: false },
        (Some(local), Some(synced), None) => match synced.matches(local) {
            // The realm removed it; the file is kept whatever the owner decides.
            true => SyncAction::Report(EntryState::RemoteDeleted {
                remote_version: synced.remote_version_id,
            }),
            // A local edit always wins locally and becomes a new realm version,
            // even when the realm deleted the object in the meantime.
            false => SyncAction::Upload { deleted: false },
        },
        // Without a base, neither side is replaced or published because equal-looking bytes may be unrelated.
        // Both remain until the owner chooses the realm head.
        (Some(local), None, Some(remote)) => match same_bytes(local, remote) {
            true => SyncAction::AdoptBase,
            false => SyncAction::ConflictCopy {
                remote_version: remote.version_id,
                upload: false,
            },
        },
        (Some(local), Some(synced), Some(remote)) => {
            let local_changed = !synced.matches(local);
            let remote_changed = synced.remote_version_id != remote.version_id;
            match (local_changed, remote_changed) {
                (false, false) => SyncAction::Nothing,
                (true, false) => SyncAction::Upload { deleted: false },
                (false, true) => SyncAction::Materialize {
                    remote_version: remote.version_id,
                    guard: synced.guard(),
                },
                (true, true) if same_bytes(local, remote) => SyncAction::AdoptBase,
                (true, true) => SyncAction::ConflictCopy {
                    remote_version: remote.version_id,
                    upload: true,
                },
            }
        }
    }
}

/// A file the owner removed while the realm head stayed the base's.
fn decide_gone(policy: SyncPolicy) -> SyncAction {
    match policy.propagate_deletes {
        true => SyncAction::Upload { deleted: true },
        false => SyncAction::Report(EntryState::LocalDeleted),
    }
}

/// Whether the local and the remote side provably hold the same bytes. An
/// unknown hash on either side is never a match.
fn same_bytes(local: &Observed, remote: &RemoteHead) -> bool {
    local.size == remote.size
        && matches!((local.blake3, remote.blake3), (Some(left), Some(right)) if left == right)
}

/// One explicit owner decision about an entry or a whole folder.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ActionKind {
    /// Replace the local bytes with the remote version.
    Replace,
    /// Keep the local bytes and publish them as a new realm version.
    KeepLocal,
    /// Move the local file into the folder's trash. It is never unlinked.
    RemoveLocal,
    /// Accept the current state and clear the pending flag.
    Resolve,
}

/// What one explicit action covered.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ActionScope {
    Entry {
        relative: String,
    },
    /// Every entry of the folder that was pending when the action ran.
    AllPending,
}

/// Outcome of one explicit action, recorded whether it applied or not.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ActionOutcome {
    Applied,
    /// The bytes the owner saw are no longer the bytes on disk.
    Stale,
    Failed {
        reason: String,
    },
}

/// One audit row. It is written in the same transaction as the write it
/// records, so an applied replacement can never be missing from the log.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncActionRecord {
    pub action_id: Ulid,
    pub folder_id: Ulid,
    pub kind: ActionKind,
    pub scope: ActionScope,
    pub actor: UserId,
    pub at_ms: u64,
    /// Hashes as they were before and after the action, for the entry it named.
    pub before: Option<[u8; 32]>,
    pub after: Option<[u8; 32]>,
    pub outcome: ActionOutcome,
    /// Where a removal put the file. It is never unlinked, so the owner can
    /// always find the bytes an action moved.
    pub trashed_to: Option<String>,
    /// Entries an all-pending action covered.
    pub entries: usize,
}

impl SyncActionRecord {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// One device version a synced folder asks its realm node to pull and commit as the owner.
/// The realm node reads it back from the device and writes its own copy.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncPull {
    pub source: VersionedObjectArn,
    pub blake3: Option<[u8; 32]>,
    pub size: u64,
    pub target_bucket: String,
    pub target_key: String,
    /// A local delete asks for a delete marker instead of a version.
    pub deleted: bool,
    /// The realm head a two-way delete or upload was planned against, or the nil id for a key
    /// without one; the marker or version is written only while that still holds.
    pub expected_head: Option<Ulid>,
}

impl SyncPull {
    /// Key of the receipt a realm node keeps once this device version committed.
    pub fn receipt_key(&self) -> Result<Vec<u8>, ConversionError> {
        receipt_key_of(
            (&self.target_bucket, &self.target_key),
            &self.source.node_id,
            self.source.version,
            self.deleted,
        )
    }
}

/// Key of the receipt of one device version committed as `bucket`/`key`.
fn receipt_key_of(
    (bucket, key): (&str, &str),
    device: &NodeId,
    version: Ulid,
    deleted: bool,
) -> Result<Vec<u8>, ConversionError> {
    Ok(postcard::to_allocvec(&(
        bucket,
        key,
        device.as_bytes(),
        version,
        deleted,
    ))?)
}

/// The receipt key a pulled version or marker names in its tags, so a member that receives it
/// answers a replayed pull too; `None` for a version no pull wrote.
pub fn tagged_receipt(
    (bucket, key): (&str, &str),
    metadata: &std::collections::HashMap<String, String>,
    deleted: bool,
) -> Option<Vec<u8>> {
    let version = Ulid::from_string(metadata.get(SYNC_VERSION_TAG)?).ok()?;
    let device: NodeId = metadata.get(ORIGIN_DEVICE_TAG)?.parse().ok()?;
    receipt_key_of((bucket, key), &device, version, deleted).ok()
}

/// The local file one realm version this device published came from. Device-local only: the
/// path never leaves the machine.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LocalOrigin {
    pub folder_id: Ulid,
    pub relative: String,
    pub modified_at_ms: Option<u64>,
    pub fingerprint: String,
}

impl LocalOrigin {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// What a realm node answers to one accepted sync pull.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncPullAck {
    pub version_id: Ulid,
    /// The same device version had already been committed.
    pub already_applied: bool,
}

/// Why a realm node refused a sync pull or a listing.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SyncRefusal {
    Unauthorized,
    Forbidden,
    NotFound,
    Invalid(String),
    Unavailable,
    /// The target key belongs to a range of a distributed bucket that this node does not
    /// coordinate; the named coordinator node takes the pull.
    Coordinator(crate::id::NodeId),
    /// The realm head moved since the device planned this request, so it was not applied.
    HeadChanged,
}

/// A stable label of `refusal` for logs.
pub fn refusal_kind(refusal: &SyncRefusal) -> &'static str {
    match refusal {
        SyncRefusal::Unauthorized => "unauthorized",
        SyncRefusal::Forbidden => "forbidden",
        SyncRefusal::NotFound => "not_found",
        SyncRefusal::Invalid(_) => "invalid",
        SyncRefusal::Unavailable => "unavailable",
        SyncRefusal::Coordinator(_) => "coordinator",
        SyncRefusal::HeadChanged => "head_changed",
    }
}

/// Where a realm node stands with one sync pull. A pull is accepted at once and polled until
/// it is done, so its length is bounded by progress, not by one exchange.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SyncPullStatus {
    /// Running; `bytes_done` of the device's `total` bytes have arrived.
    Pending {
        bytes_done: u64,
        total: u64,
    },
    Done(SyncPullAck),
    Refused(SyncRefusal),
    /// The node runs no such pull and holds no receipt for it, as after a restart.
    Unknown,
}

/// Opaque continuation of a bounded head listing.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncListCursor {
    pub key: String,
    pub version_id: Option<Ulid>,
}

/// A bounded page of remote heads. The bound holds at decode too, because a
/// peer supplies the bytes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "SyncPageParts")]
pub struct SyncVersionPage {
    heads: Vec<RemoteHead>,
    next_cursor: Option<SyncListCursor>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SyncPageParts {
    heads: Vec<RemoteHead>,
    next_cursor: Option<SyncListCursor>,
}

impl SyncVersionPage {
    pub fn new(
        heads: Vec<RemoteHead>,
        next_cursor: Option<SyncListCursor>,
    ) -> Result<Self, ConversionError> {
        if heads.len() > MAX_SYNC_PAGE {
            return Err(ConversionError::FromStrError(
                "a synced-folder listing page is bounded".to_string(),
            ));
        }
        Ok(Self { heads, next_cursor })
    }

    pub fn heads(&self) -> &[RemoteHead] {
        &self.heads
    }

    pub fn next_cursor(&self) -> Option<&SyncListCursor> {
        self.next_cursor.as_ref()
    }

    pub fn into_parts(self) -> (Vec<RemoteHead>, Option<SyncListCursor>) {
        (self.heads, self.next_cursor)
    }
}

impl TryFrom<SyncPageParts> for SyncVersionPage {
    type Error = ConversionError;

    fn try_from(parts: SyncPageParts) -> Result<Self, Self::Error> {
        Self::new(parts.heads, parts.next_cursor)
    }
}

/// Requested page size, clamped to the documented maximum.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "usize")]
pub struct SyncPageLimit(usize);

impl SyncPageLimit {
    pub fn new(limit: usize) -> Self {
        Self(limit.clamp(1, MAX_SYNC_PAGE))
    }

    pub fn get(self) -> usize {
        self.0
    }
}

impl Default for SyncPageLimit {
    fn default() -> Self {
        Self(MAX_SYNC_PAGE)
    }
}

impl TryFrom<usize> for SyncPageLimit {
    type Error = ConversionError;

    fn try_from(limit: usize) -> Result<Self, Self::Error> {
        if limit == 0 || limit > MAX_SYNC_PAGE {
            return Err(ConversionError::FromStrError(
                "a synced-folder page limit is bounded".to_string(),
            ));
        }
        Ok(Self(limit))
    }
}

/// The device-local bucket a folder is observed as. The owner never names it:
/// a derived name cannot collide with a bucket they already use.
pub fn folder_bucket(folder_id: Ulid) -> String {
    format!("folder-{}", folder_id.to_string().to_lowercase())
}

/// The folder whose device-local bucket `bucket` is, if it is one.
pub fn bucket_folder(bucket: &str) -> Option<Ulid> {
    let folder_id = Ulid::from_string(bucket.strip_prefix("folder-")?).ok()?;
    (folder_bucket(folder_id) == bucket).then_some(folder_id)
}

#[cfg(test)]
#[path = "synced_folder_tests.rs"]
mod tests;
