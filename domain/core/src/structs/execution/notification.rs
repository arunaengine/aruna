//! Notification records and inbox, outbox and prune keys, with the per class retention.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use byteview::ByteView;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::effects::Effect;
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::structs::execution::notification_watch::{
    WatchAuthorizationBinding, WatchEvent, WatchEventMask, WatchSubscription,
};
use crate::structs::identity::realm::RealmId;
use crate::task::{TaskEffect, TaskKey};
use crate::types::{GroupId, Key};
use crate::user::id::UserId;

pub const DIRECT_TTL_MS: u64 = 90 * 24 * 60 * 60 * 1000;
pub const TRANSIENT_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1000;
pub const TRANSIENT_USER_CAP: usize = 500;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationRecord {
    pub notification_id: Ulid,
    pub recipient: UserId,
    pub class: NotificationClass,
    pub kind: NotificationKind,
    pub created_at_ms: u64,
    pub read_at_ms: Option<u64>,
    pub watch_authorization: Option<WatchAuthorizationBinding>,
}

impl NotificationRecord {
    pub fn new(
        notification_id: Ulid,
        recipient: UserId,
        class: NotificationClass,
        kind: NotificationKind,
        created_at_ms: u64,
    ) -> Self {
        Self {
            notification_id,
            recipient,
            class,
            kind,
            created_at_ms,
            read_at_ms: None,
            watch_authorization: None,
        }
    }

    /// True when this is a bucket deletion that removes `other`: a notice of the same recipient
    /// about the deleted bucket, made no later than the deletion.
    pub fn purges(&self, other: &NotificationRecord) -> bool {
        let NotificationKind::BucketDeleted { .. } = &self.kind else {
            return false;
        };
        self.recipient == other.recipient
            && other.created_at_ms <= self.created_at_ms
            && other.kind.bucket().is_some()
            && other.kind.bucket() == self.kind.bucket()
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.created_at_ms.saturating_add(self.class.ttl_ms())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(from_exact_bytes(bytes)?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NotificationClass {
    Direct,
    Transient,
}

impl NotificationClass {
    pub fn ttl_ms(&self) -> u64 {
        match self {
            NotificationClass::Direct => DIRECT_TTL_MS,
            NotificationClass::Transient => TRANSIENT_TTL_MS,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NotificationKind {
    AddedToGroup {
        group_id: GroupId,
        actor_user_id: UserId,
    },
    RemovedFromGroup {
        group_id: GroupId,
        actor_user_id: UserId,
    },
    GroupMemberAdded {
        group_id: GroupId,
        member_user_id: UserId,
        actor_user_id: UserId,
    },
    NodeOnboarded {
        realm_id: RealmId,
        node_id: NodeId,
    },
    MetadataCreated {
        path: String,
        group_id: GroupId,
        document_id: Ulid,
        actor_user_id: UserId,
    },
    DataUploaded {
        path: String,
        group_id: GroupId,
        node_id: NodeId,
        bucket: String,
        key: String,
        size_bytes: u64,
        actor_user_id: UserId,
    },
    SyncCompleted {
        path: String,
        group_id: GroupId,
        node_id: NodeId,
        bucket: String,
        relationship_id: Ulid,
        versions_synced: u64,
        actor_user_id: UserId,
    },
    SyncFailed {
        path: String,
        group_id: GroupId,
        node_id: NodeId,
        bucket: String,
        relationship_id: Ulid,
        error: String,
        actor_user_id: UserId,
    },
    GroupJoinRequested {
        group_id: GroupId,
        request_id: Ulid,
        actor_user_id: UserId,
    },
    /// A node restart locked an unlocked encrypted bucket; a holder must unlock it again.
    #[serde(rename = "BucketLockedByRestart")]
    BucketRestartLocked {
        bucket: String,
        node_id: NodeId,
        group_id: GroupId,
    },
    /// The holders of an encrypted bucket no longer meet the recovery rule, for example after
    /// an admin lost the group admin role.
    BucketRecoveryDegraded {
        bucket: String,
        node_id: NodeId,
        group_id: GroupId,
    },
    /// A member waits for scoped bucket keys after a grant by an admin who holds no key.
    BucketKeyPending {
        bucket: String,
        node_id: NodeId,
        group_id: GroupId,
        member_user_id: UserId,
    },
    /// A visitor uploaded a file through one of the recipient's share links.
    ShareUpload {
        share_id: Ulid,
        node_id: NodeId,
        group_id: GroupId,
        bucket: String,
        key: String,
        size_bytes: u64,
    },
    /// The bucket was deleted: the inbox holder drops the recipient's earlier notices about
    /// it and never stores this record.
    BucketDeleted {
        bucket: String,
        node_id: NodeId,
        group_id: GroupId,
    },
    /// A manager widened who may use a named secret, or how. The group names a group secret,
    /// the node a node secret; neither names a realm secret.
    SecretUseWidened {
        name: String,
        group_id: Option<GroupId>,
        node_id: Option<NodeId>,
        actor_user_id: UserId,
    },
    /// Fixed plain-text notice sent by an approved automation's notify stage.
    AutomationNotice {
        group_id: GroupId,
        automation_id: Ulid,
        firing_id: Ulid,
        stage: String,
        message: String,
        run_link: String,
    },
    /// The recipient deleted this dataset. It is still there, since the actor had changed it before
    /// the deletion was known.
    DatasetKept {
        path: String,
        group_id: GroupId,
        document_id: Ulid,
        actor_user_id: UserId,
    },
    /// A change of the recipient went with this dataset. Whoever deleted it did not know the change,
    /// but the two lie too far apart in time for the dataset to stay.
    ChangeDropped {
        path: String,
        group_id: GroupId,
        document_id: Ulid,
    },
}

impl NotificationKind {
    /// Stable category string for per-kind preferences (#288). Never change an
    /// existing mapping.
    pub fn category(&self) -> &'static str {
        match self {
            NotificationKind::AddedToGroup { .. }
            | NotificationKind::RemovedFromGroup { .. }
            | NotificationKind::GroupMemberAdded { .. }
            | NotificationKind::GroupJoinRequested { .. } => "group.membership",
            NotificationKind::NodeOnboarded { .. } => "node.onboarding",
            NotificationKind::MetadataCreated { .. }
            | NotificationKind::DataUploaded { .. }
            | NotificationKind::SyncCompleted { .. }
            | NotificationKind::SyncFailed { .. } => "resource.watch",
            NotificationKind::BucketRestartLocked { .. }
            | NotificationKind::BucketRecoveryDegraded { .. }
            | NotificationKind::BucketKeyPending { .. } => "bucket.encryption",
            NotificationKind::ShareUpload { .. } => "share.upload",
            NotificationKind::BucketDeleted { .. } => "bucket.deleted",
            NotificationKind::SecretUseWidened { .. } => "secret.use",
            NotificationKind::AutomationNotice { .. } => "automation.notice",
            NotificationKind::DatasetKept { .. } => "dataset.kept",
            NotificationKind::ChangeDropped { .. } => "change.dropped",
        }
    }

    /// Stable machine-readable variant name for API payloads.
    pub fn name(&self) -> &'static str {
        match self {
            NotificationKind::AddedToGroup { .. } => "added_to_group",
            NotificationKind::RemovedFromGroup { .. } => "removed_from_group",
            NotificationKind::GroupMemberAdded { .. } => "group_member_added",
            NotificationKind::GroupJoinRequested { .. } => "group_join_requested",
            NotificationKind::NodeOnboarded { .. } => "node_onboarded",
            NotificationKind::MetadataCreated { .. } => "metadata_created",
            NotificationKind::DataUploaded { .. } => "data_uploaded",
            NotificationKind::SyncCompleted { .. } => "sync_completed",
            NotificationKind::SyncFailed { .. } => "sync_failed",
            NotificationKind::BucketRestartLocked { .. } => "bucket_locked_by_restart",
            NotificationKind::BucketRecoveryDegraded { .. } => "bucket_recovery_degraded",
            NotificationKind::BucketKeyPending { .. } => "bucket_key_pending",
            NotificationKind::ShareUpload { .. } => "share_upload",
            NotificationKind::BucketDeleted { .. } => "bucket_deleted",
            NotificationKind::SecretUseWidened { .. } => "secret_use_widened",
            NotificationKind::AutomationNotice { .. } => "automation_notice",
            NotificationKind::DatasetKept { .. } => "dataset_kept",
            NotificationKind::ChangeDropped { .. } => "change_dropped",
        }
    }

    /// The node and bucket a notice is about, if it names one.
    pub fn bucket(&self) -> Option<(NodeId, &str)> {
        match self {
            NotificationKind::DataUploaded {
                node_id, bucket, ..
            }
            | NotificationKind::SyncCompleted {
                node_id, bucket, ..
            }
            | NotificationKind::SyncFailed {
                node_id, bucket, ..
            }
            | NotificationKind::BucketRestartLocked {
                node_id, bucket, ..
            }
            | NotificationKind::BucketRecoveryDegraded {
                node_id, bucket, ..
            }
            | NotificationKind::BucketKeyPending {
                node_id, bucket, ..
            }
            | NotificationKind::ShareUpload {
                node_id, bucket, ..
            }
            | NotificationKind::BucketDeleted {
                node_id, bucket, ..
            } => Some((*node_id, bucket)),
            _ => None,
        }
    }
}

/// Typed post-commit event emitted by mutating operations (event plane). Never
/// persisted raw; consumed by routing (operations crate) only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResourceEvent {
    GroupMemberAdded {
        group_id: GroupId,
        affected_user: UserId,
        actor_user_id: UserId,
    },
    GroupMemberRemoved {
        group_id: GroupId,
        affected_user: UserId,
        actor_user_id: UserId,
    },
    NodeOnboarded {
        realm_id: RealmId,
        node_id: NodeId,
    },
    GroupJoinRequested {
        group_id: GroupId,
        request_id: Ulid,
        actor_user_id: UserId,
    },
    /// Goes to the managers of the secret, the acting one included, since a stolen session
    /// could widen use.
    SecretUseWidened {
        name: String,
        group_id: Option<GroupId>,
        node_id: Option<NodeId>,
        actor_user_id: UserId,
    },
}

/// Durable origin-node outbox row (transport plane). Holder is NOT stored: it is
/// re-resolved on every drain so deliveries re-rank when the eligible set changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationOutboxRecord {
    pub outbox_id: Ulid,
    pub record: NotificationRecord,
}

impl NotificationOutboxRecord {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(from_exact_bytes(bytes)?)
    }
}

/// One request to the notification holder `node`, answered by one frame.
#[derive(Debug, Clone, PartialEq)]
pub struct NotificationRequest {
    pub node: NodeId,
    pub message: NotificationTransportMessage,
}

/// Bytes of one request or answer frame.
pub const MAX_NOTIFICATION_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NotificationTransportMessage {
    DeliverBatch {
        records: Vec<NotificationRecord>,
    },
    DeliverAck {
        written: u32,
    },
    List {
        recipient: UserId,
        cursor: Option<Vec<u8>>,
        limit: u32,
    },
    ListResult {
        records: Vec<NotificationRecord>,
        next_cursor: Option<Vec<u8>>,
    },
    UnreadCount {
        recipient: UserId,
    },
    UnreadCountResult {
        count: u32,
        capped: bool,
    },
    MarkRead {
        recipient: UserId,
        ids: Vec<Ulid>,
        up_to_ms: Option<u64>,
    },
    MarkReadResult {
        marked: u32,
    },
    Reject(String),
    CreateWatch {
        owner: UserId,
        path_prefix: String,
        event_mask: WatchEventMask,
        authorization: WatchAuthorizationBinding,
    },
    WatchCreated {
        subscription: WatchSubscription,
    },
    DeleteWatch {
        owner: UserId,
        watch_id: Ulid,
    },
    WatchDeleted,
    ListWatches {
        owner: UserId,
    },
    WatchList {
        subscriptions: Vec<WatchSubscription>,
    },
    DeliverWatchEvents {
        events: Vec<WatchEvent>,
    },
    WatchEventsAck {
        written: u32,
    },
    /// The holder could not take the request now and stored nothing; the sender keeps it and
    /// tries again later, unlike after a `Reject`.
    Unavailable(String),
    /// The inbox of `recipient` holds all the transient notices it may keep, so the holder stored
    /// nothing; the sender holds back some of that recipient's transient rows and sends the rest.
    InboxFull {
        recipient: UserId,
    },
    /// Moves stored inbox records from a former holder to the current holder without queuing
    /// email or webhook deliveries; answered by `DeliverAck`.
    MoveInbox {
        records: Vec<NotificationRecord>,
    },
}

impl NotificationTransportMessage {
    pub fn label(&self) -> &'static str {
        match self {
            NotificationTransportMessage::DeliverBatch { .. } => "deliver_batch",
            NotificationTransportMessage::DeliverAck { .. } => "deliver_ack",
            NotificationTransportMessage::List { .. } => "list",
            NotificationTransportMessage::ListResult { .. } => "list_result",
            NotificationTransportMessage::UnreadCount { .. } => "unread_count",
            NotificationTransportMessage::UnreadCountResult { .. } => "unread_count_result",
            NotificationTransportMessage::MarkRead { .. } => "mark_read",
            NotificationTransportMessage::MarkReadResult { .. } => "mark_read_result",
            NotificationTransportMessage::Reject(_) => "reject",
            NotificationTransportMessage::CreateWatch { .. } => "create_watch",
            NotificationTransportMessage::WatchCreated { .. } => "watch_created",
            NotificationTransportMessage::DeleteWatch { .. } => "delete_watch",
            NotificationTransportMessage::WatchDeleted => "watch_deleted",
            NotificationTransportMessage::ListWatches { .. } => "list_watches",
            NotificationTransportMessage::WatchList { .. } => "watch_list",
            NotificationTransportMessage::DeliverWatchEvents { .. } => "deliver_watch_events",
            NotificationTransportMessage::WatchEventsAck { .. } => "watch_events_ack",
            NotificationTransportMessage::Unavailable(_) => "unavailable",
            NotificationTransportMessage::InboxFull { .. } => "inbox_full",
            NotificationTransportMessage::MoveInbox { .. } => "move_inbox",
        }
    }
}

/// Result of a holder-local inbox upsert: `recipients` lists, in first-seen order, those that
/// gained or lost a record, so a caller wakes each once; a pure redelivery reports zero writes.
/// `purged` counts records a bucket deletion removed, `cutoffs` the deletion times it stored.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InboxWriteOutcome {
    pub written: usize,
    pub recipients: Vec<UserId>,
    pub purged: usize,
    pub cutoffs: usize,
    /// Batch records the inbox holds after the write, new or already present, never discarded.
    pub held: Vec<NotificationRecord>,
}

pub fn invert_timestamp_ms(timestamp_ms: u64) -> u64 {
    u64::MAX - timestamp_ms
}

pub fn notification_inbox_key(recipient: UserId, created_at_ms: u64, notification_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(72);
    bytes.extend_from_slice(&recipient.to_storage_key());
    bytes.extend_from_slice(&invert_timestamp_ms(created_at_ms).to_be_bytes());
    bytes.extend_from_slice(&notification_id.to_bytes());
    ByteView::from(bytes)
}

/// The deletion cutoff row of one recipient for the bucket a notice names.
pub fn notification_cutoff_key(recipient: UserId, node_id: NodeId, bucket: &str) -> Key {
    let mut bytes = recipient.to_storage_key();
    bytes.extend_from_slice(node_id.as_bytes());
    bytes.extend_from_slice(bucket.as_bytes());
    ByteView::from(bytes)
}

pub fn notification_inbox_prefix(recipient: UserId) -> Key {
    ByteView::from(recipient.to_storage_key())
}

pub fn notification_inbox_cursor(created_at_ms: u64, notification_id: Ulid) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(24);
    bytes.extend_from_slice(&invert_timestamp_ms(created_at_ms).to_be_bytes());
    bytes.extend_from_slice(&notification_id.to_bytes());
    bytes
}

pub fn parse_inbox_key(key: &[u8]) -> Result<(UserId, u64, Ulid), ConversionError> {
    if key.len() != 72 {
        return Err(ConversionError::InvalidLength(format!(
            "expected 72-byte notification inbox key, got {} bytes",
            key.len()
        )));
    }
    let recipient = UserId::from_storage_key(&key[..48])?;
    let created_at_ms = invert_timestamp_ms(u64::from_be_bytes(key[48..56].try_into()?));
    let notification_id = Ulid::from_bytes(key[56..72].try_into()?);
    Ok((recipient, created_at_ms, notification_id))
}

pub fn notification_prune_key(record: &NotificationRecord) -> Key {
    let mut bytes = Vec::with_capacity(72);
    bytes.extend_from_slice(&record.expires_at_ms().to_be_bytes());
    bytes.extend_from_slice(&record.recipient.to_storage_key());
    bytes.extend_from_slice(&record.notification_id.to_bytes());
    ByteView::from(bytes)
}

pub fn parse_prune_key(key: &[u8]) -> Result<(u64, UserId, Ulid), ConversionError> {
    if key.len() != 72 {
        return Err(ConversionError::InvalidLength(format!(
            "expected 72-byte notification prune index key, got {} bytes",
            key.len()
        )));
    }
    let expires_at_ms = u64::from_be_bytes(key[..8].try_into()?);
    let recipient = UserId::from_storage_key(&key[8..56])?;
    let notification_id = Ulid::from_bytes(key[56..72].try_into()?);
    Ok((expires_at_ms, recipient, notification_id))
}

pub fn notification_outbox_key(outbox_id: Ulid) -> Key {
    ByteView::from(outbox_id.to_bytes())
}

/// The outbox row of one notification record.
pub fn new_outbox_record(outbox_id: Ulid, record: NotificationRecord) -> NotificationOutboxRecord {
    NotificationOutboxRecord { outbox_id, record }
}

/// Arms the notification outbox drain now.
pub fn schedule_drain_effect() -> Effect {
    Effect::Task(TaskEffect::ResetTimer {
        key: TaskKey::DrainNotificationOutbox,
        after: Duration::ZERO,
    })
}

fn from_exact_bytes<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, postcard::Error> {
    match postcard::take_from_bytes(bytes)? {
        (record, []) => Ok(record),
        _ => Err(postcard::Error::SerdeDeCustom),
    }
}

#[cfg(test)]
#[path = "inbox_record_tests.rs"]
mod tests;
