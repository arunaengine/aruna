//! Names the plain columns of the keyspaces operators ask about most and reads them from a row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt::Display;
use std::time::{SystemTime, UNIX_EPOCH};

use aruna_core::document::DocumentOutboxRecord;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_RECLAIM_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, DEAD_LETTER_KEYSPACE, FAMILY_OUTBOX_KEYSPACE, GROUP_KEYSPACE,
    JOB_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE, METADATA_INDEX_KEYSPACE, NODE_INFO_KEYSPACE,
    NOTIFICATION_OUTBOX_KEYSPACE, PENDING_LOCATION_KEYSPACE, REALM_CONFIG_KEYSPACE,
    REPLICATION_JOB_KEYSPACE, S3_BUCKET_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_QUARANTINE_KEYSPACE,
    TASK_TIMER_KEYSPACE, UPLOAD_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::metadata::{DeadLetterRecord, MetadataMaterializationRecord};
use aruna_core::structs::execution::job::identity::{JobId, RECORD_KEY_PREFIX};
use aruna_core::structs::execution::job::local::{JobRecord, job_record_key};
use aruna_core::structs::execution::job::record_rows::OutboxEntry;
use aruna_core::structs::execution::notification::NotificationOutboxRecord;
use aruna_core::structs::identity::group::Group;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BlobCleanupWork, BlobHeadKey, BlobLocationKey, BlobVersion,
    BlobVersionState, BucketInfo, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::cleanup::{ReclaimCandidate, ReclaimCandidateKey};
use aruna_core::structs::storage::format::{Compression, EncodingClass};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::multipart::MultipartUpload;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::structs::storage::replication_queue::BlobJobRecord;
use aruna_core::structs::sync_quarantine::SyncQuarantineRecord;
use aruna_core::task::PersistedTaskTimer;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::EMAIL_ATTRIBUTE;
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::types::Value;
use ulid::Ulid;

use super::secrets::hide_logins;
use crate::explorer::reader::KeyRange;

/// The plain columns of one keyspace.
pub(super) struct PlainTable {
    pub(super) keyspace: &'static str,
    pub(super) columns: &'static [Column],
    /// Reads the cells of a row in the order of `columns`.
    pub(super) read: fn(&[u8], &[u8]) -> PlainRow,
    /// The filters that name a key range, the narrowest first.
    pub(super) seeks: &'static [Seek],
}

/// The tables with plain columns.
pub(super) const PLAIN_TABLES: &[PlainTable] = &[
    PlainTable {
        keyspace: USER_KEYSPACE,
        columns: &[
            text("user_id"),
            text("name"),
            text("email"),
            text("subjects"),
            number("deactivated"),
            text("service_group"),
        ],
        read: user_row,
        seeks: &[one(&["user_id"], |names| {
            let user = UserId::from_string(names[0]).ok()?;
            Some(KeyRange::exact(user.to_storage_key()))
        })],
    },
    PlainTable {
        keyspace: GROUP_KEYSPACE,
        columns: &[
            text("group_id"),
            text("name"),
            text("owner"),
            text("realm_id"),
            number("roles"),
        ],
        read: group_row,
        seeks: &[one(&["group_id"], ulid_range)],
    },
    PlainTable {
        keyspace: REALM_CONFIG_KEYSPACE,
        columns: &[
            text("realm_id"),
            text("description"),
            number("node_count"),
            text("nodes"),
            text("oidc_issuers"),
            number("plugin_installs"),
        ],
        read: realm_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: NODE_INFO_KEYSPACE,
        columns: &[
            text("node_id"),
            text("api_url"),
            text("s3_url"),
            number("executors"),
            number("compute_draining"),
            number("leaving"),
            text("updated_at"),
        ],
        read: node_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: S3_BUCKET_KEYSPACE,
        columns: &[
            text("bucket"),
            text("group_id"),
            text("created_at"),
            text("created_by"),
            text("compression"),
            number("distributed"),
        ],
        read: bucket_row,
        seeks: &[one(&["bucket"], |names| {
            Some(KeyRange::exact(names[0].into()))
        })],
    },
    PlainTable {
        keyspace: BLOB_HEAD_KEYSPACE,
        columns: &[
            text("bucket"),
            text("object_key"),
            text("version_id"),
            number("generation"),
        ],
        read: head_row,
        seeks: &[
            one(&["bucket", "object_key"], |names| {
                let key = BlobHeadKey::object_prefix(names[0], names[1]).ok()?;
                Some(KeyRange::exact(key))
            }),
            many(&["bucket"], |names| {
                let prefix = BlobHeadKey::bucket_prefix(names[0]).ok()?;
                Some(KeyRange::prefix(prefix))
            }),
        ],
    },
    PlainTable {
        keyspace: BLOB_VERSIONS_KEYSPACE,
        columns: &[
            text("bucket"),
            text("object_key"),
            text("version_id"),
            text("state"),
            number("source_size"),
            text("blake3"),
            text("backend"),
            text("encoding"),
            text("archive_id"),
            text("created_at"),
            text("created_by"),
        ],
        read: version_row,
        seeks: &[
            one(&["bucket", "object_key", "version_id"], |names| {
                let version = names[2].parse().ok()?;
                let key = VersionKey::new(names[0], names[1], version).to_bytes();
                Some(KeyRange::exact(key.ok()?))
            }),
            few(&["bucket", "object_key"], |names| {
                let prefix = VersionKey::object_prefix(names[0], names[1]).ok()?;
                Some(KeyRange::prefix(prefix))
            }),
            many(&["bucket"], |names| {
                let prefix = VersionKey::bucket_prefix(names[0]).ok()?;
                Some(KeyRange::prefix(prefix))
            }),
        ],
    },
    PlainTable {
        keyspace: BLOB_LOCATIONS_KEYSPACE,
        columns: &[
            text("blake3"),
            text("encoding"),
            text("backend"),
            number("size"),
            number("stored_size"),
            text("storage_class"),
            text("root"),
            text("storage_bucket"),
            text("path"),
            text("created_at"),
            text("created_by"),
            number("staging"),
            number("partial"),
        ],
        read: location_row,
        seeks: &[few(&["blake3"], |names| {
            let hash = hex::decode(names[0]).ok()?;
            (hash.len() == 32).then(|| KeyRange::prefix(hash))
        })],
    },
    PlainTable {
        keyspace: PENDING_LOCATION_KEYSPACE,
        columns: &[
            text("archive_id"),
            text("backend"),
            number("size"),
            text("storage_bucket"),
            text("path"),
            text("created_at"),
        ],
        read: archive_row,
        seeks: &[few(&["archive_id"], |names| {
            let id: Ulid = names[0].parse().ok()?;
            Some(KeyRange::prefix(id.to_bytes().to_vec()))
        })],
    },
    PlainTable {
        keyspace: UPLOAD_KEYSPACE,
        columns: &[
            text("upload_id"),
            text("bucket"),
            text("object_key"),
            text("state"),
            text("backend"),
            text("created_at"),
            text("created_by"),
        ],
        read: upload_row,
        seeks: &[one(&["upload_id"], ulid_range)],
    },
    PlainTable {
        keyspace: METADATA_INDEX_KEYSPACE,
        columns: &[
            text("group_id"),
            text("document_id"),
            text("path"),
            text("graph_iri"),
            number("public"),
            number("holders"),
            text("created_at"),
            text("updated_at"),
        ],
        read: document_row,
        seeks: &[many(&["group_id"], |names| {
            let group: Ulid = names[0].parse().ok()?;
            Some(KeyRange::prefix(group.to_bytes().to_vec()))
        })],
    },
    PlainTable {
        keyspace: JOB_KEYSPACE,
        columns: &[
            text("job_id"),
            text("kind"),
            text("state"),
            text("group_id"),
            text("created_by"),
            text("owner_node"),
            text("created_at"),
            text("due_at"),
            text("started_at"),
            text("finished_at"),
            number("attempts"),
            number("cancel_requested"),
            text("error"),
        ],
        read: job_row,
        seeks: &[one(&["job_id"], |names| {
            let id: Ulid = names[0].parse().ok()?;
            let job = JobId::try_from_bytes(id.to_bytes()).ok()?;
            Some(KeyRange::exact(job_record_key(job).to_vec()))
        })],
    },
    PlainTable {
        keyspace: BLOB_CLEANUP_KEYSPACE,
        columns: &[
            text("cleanup_id"),
            text("work"),
            text("backend"),
            text("storage_bucket"),
            text("path"),
        ],
        read: cleanup_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: BLOB_RECLAIM_KEYSPACE,
        columns: &[
            text("backend"),
            text("encoding"),
            text("blake3"),
            text("queued_at"),
        ],
        read: reclaim_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: REPLICATION_JOB_KEYSPACE,
        columns: &[
            text("job_id"),
            text("bucket"),
            text("target_node"),
            text("queued_at"),
            text("due_at"),
            number("attempts"),
            text("error"),
        ],
        read: replication_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: SYNC_OUTBOX_KEYSPACE,
        columns: &[
            text("outbox_id"),
            text("event"),
            text("target_table"),
            text("target_key_hex"),
            number("peers"),
            text("updated_at"),
        ],
        read: outbox_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: SYNC_QUARANTINE_KEYSPACE,
        columns: &[
            text("topic_id"),
            text("actor_id"),
            number("actor_sequence"),
            number("position"),
            text("reason"),
            text("quarantined_at"),
            number("acknowledged"),
        ],
        read: quarantine_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: NOTIFICATION_OUTBOX_KEYSPACE,
        columns: &[text("outbox_id"), text("recipient"), text("created_at")],
        read: notice_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: MATERIALIZATION_JOB_KEYSPACE,
        columns: &[
            text("document_id"),
            text("event_id"),
            text("due_at"),
            number("attempts"),
            number("failures"),
        ],
        read: materialization_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: DEAD_LETTER_KEYSPACE,
        columns: &[
            text("document_id"),
            text("event_id"),
            text("parked_at"),
            text("requeue_at"),
            number("parks"),
            text("error"),
        ],
        read: parked_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: FAMILY_OUTBOX_KEYSPACE,
        columns: &[text("queued_at"), number("delivered"), number("rejections")],
        read: family_row,
        seeks: &[],
    },
    PlainTable {
        keyspace: TASK_TIMER_KEYSPACE,
        columns: &[text("task"), text("due_at")],
        read: timer_row,
        seeks: &[],
    },
];

/// One column of a table and what it holds.
#[derive(Clone, Copy, Debug)]
pub(super) struct Column {
    pub(super) name: &'static str,
    pub(super) kind: ColumnKind,
    /// `SELECT *` leaves a detail column out; naming it reads it.
    pub(super) detail: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ColumnKind {
    Text,
    Number,
}

impl ColumnKind {
    /// A type name that SQLite and PostgreSQL both know; `NUMERIC` holds every unsigned value.
    pub(super) fn sql_name(self) -> &'static str {
        match self {
            Self::Text => "TEXT",
            Self::Number => "NUMERIC",
        }
    }
}

pub(super) const fn text(name: &'static str) -> Column {
    Column {
        name,
        kind: ColumnKind::Text,
        detail: false,
    }
}

pub(super) const fn number(name: &'static str) -> Column {
    Column {
        name,
        kind: ColumnKind::Number,
        detail: false,
    }
}

/// The key range that values of `columns` select. Without a range the whole table is read.
pub(super) struct Seek {
    pub(super) columns: &'static [&'static str],
    pub(super) range: fn(&[&str]) -> Option<KeyRange>,
    /// Rows the range holds, roughly, so the planner starts a join at the right table.
    pub(super) rows: i64,
}

const fn one(columns: &'static [&'static str], range: fn(&[&str]) -> Option<KeyRange>) -> Seek {
    Seek {
        columns,
        range,
        rows: 1,
    }
}

const fn few(columns: &'static [&'static str], range: fn(&[&str]) -> Option<KeyRange>) -> Seek {
    Seek {
        columns,
        range,
        rows: 10,
    }
}

const fn many(columns: &'static [&'static str], range: fn(&[&str]) -> Option<KeyRange>) -> Seek {
    Seek {
        columns,
        range,
        rows: 10_000,
    }
}

/// The cells of one row, and why its value could not be decoded.
pub(super) struct PlainRow {
    pub(super) cells: Vec<Value>,
    pub(super) error: Option<String>,
}

fn row<T, E: Display>(value: &Result<T, E>, cells: Vec<Value>) -> PlainRow {
    PlainRow {
        cells,
        error: value.as_ref().err().map(E::to_string),
    }
}

fn user_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = User::from_bytes(value);
    let user = decoded.as_ref().ok();
    let cells = vec![
        shown(UserId::from_storage_key(key).ok()),
        shown(user.map(|user| &user.name)),
        shown(user.and_then(|user| user.attributes.get(EMAIL_ATTRIBUTE))),
        json(user.map(|user| &user.subject_ids)),
        flag(user.map(User::is_deactivated)),
        shown(user.and_then(User::service_group)),
    ];
    row(&decoded, cells)
}

fn group_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = Group::from_bytes(value);
    let group = decoded.as_ref().ok();
    let cells = vec![
        shown(key_ulid(key)),
        shown(group.map(|group| &group.display_name)),
        shown(group.map(|group| group.owner)),
        shown(group.map(|group| group.realm_id)),
        count(group.map(|group| group.roles.len() as u64)),
    ];
    row(&decoded, cells)
}

fn realm_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = RealmConfigDocument::from_bytes(value);
    let config = decoded.as_ref().ok();
    let issuers = config.map(|config| {
        let providers = config.oidc_providers.iter();
        providers
            .map(|provider| &provider.issuer)
            .collect::<Vec<_>>()
    });
    let cells = vec![
        shown(config.map(|config| config.realm_id)),
        shown(config.map(|config| &config.description)),
        count(config.map(|config| config.nodes.len() as u64)),
        json(config.map(|config| &config.nodes)),
        json(issuers),
        count(config.map(|config| config.installs.len() as u64)),
    ];
    row(&decoded, cells)
}

fn node_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = NodeInfoDocument::from_bytes(value);
    let info = decoded.as_ref().ok();
    let url = |url: Option<&String>| shown(url.map(|url| hide_logins(url)));
    let cells = vec![
        shown(info.map(|info| info.node_id)),
        url(info.and_then(|info| info.urls.api.as_ref())),
        url(info.and_then(|info| info.urls.s3.as_ref())),
        count(info.map(|info| info.executors.len() as u64)),
        flag(info.map(|info| info.compute_draining)),
        flag(info.map(|info| info.leaving)),
        millis(info.map(|info| info.updated_at_ms)),
    ];
    row(&decoded, cells)
}

fn bucket_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BucketInfo::from_bytes(value);
    let info = decoded.as_ref().ok();
    let cells = vec![
        shown(std::str::from_utf8(key).ok()),
        shown(info.map(|info| info.group_id)),
        time(info.map(|info| info.created_at)),
        shown(info.map(|info| info.created_by)),
        shown(info.map(|info| match info.compression {
            Compression::Off => "off".to_string(),
            Compression::Zstd { level } => format!("zstd:{level}"),
        })),
        flag(info.map(|info| info.distribution.is_some())),
    ];
    row(&decoded, cells)
}

fn head_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = CurrentVersionPointer::from_bytes(value);
    let (name, head) = (BlobHeadKey::from_bytes(key).ok(), decoded.as_ref().ok());
    let cells = vec![
        shown(name.as_ref().map(|name| &name.bucket)),
        shown(name.as_ref().map(|name| &name.key)),
        shown(head.map(|head| head.version_id)),
        count(head.map(|head| head.generation)),
    ];
    row(&decoded, cells)
}

fn version_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BlobVersion::from_bytes(value);
    let name = VersionKey::from_bytes(key).ok();
    let name = name.as_ref();
    let version = decoded.as_ref().ok();
    let (mut size, mut copy, mut pending) = (None, None, None);
    let state = version.map(|version| match &version.state {
        BlobVersionState::Materialized {
            blob_hash,
            backend,
            encoding,
            ..
        } => {
            copy = Some((hex::encode(blob_hash), backend, encoding_name(encoding)));
            "stored"
        }
        BlobVersionState::Reference {
            cached_metadata, ..
        } => {
            size = Some(cached_metadata.content_length);
            "reference"
        }
        BlobVersionState::Deleted => "deleted",
        BlobVersionState::PendingContent { archive, .. } => {
            pending = Some(archive);
            "pending"
        }
    });
    let cells = vec![
        shown(name.map(|name| &name.bucket)),
        shown(name.map(|name| &name.key)),
        shown(name.map(|name| name.version_id)),
        shown(state),
        count(size),
        shown(copy.as_ref().map(|(hash, ..)| hash)),
        shown((copy.as_ref().map(|(_, backend, _)| *backend)).or(pending.map(|key| &key.backend))),
        shown(copy.as_ref().map(|(.., encoding)| encoding)),
        shown(pending.map(|key| key.archive_id)),
        time(version.map(|version| version.created_at)),
        shown(version.map(|version| version.created_by)),
    ];
    row(&decoded, cells)
}

fn location_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BackendLocation::from_bytes(value);
    let name = BlobLocationKey::from_bytes(key).ok();
    let name = name.as_ref();
    let copy = decoded.as_ref().ok();
    let cells = vec![
        shown(name.map(|name| hex::encode(name.blake3_hash))),
        shown(name.map(|name| encoding_name(&name.encoding))),
        shown(name.map(|name| &name.backend)),
        count(copy.map(|copy| copy.blob_size)),
        count(copy.map(BackendLocation::stored_size)),
        shown(copy.and_then(|copy| copy.storage_class.as_ref())),
        shown(copy.map(|copy| &copy.root)),
        shown(copy.map(|copy| &copy.storage_bucket)),
        shown(copy.map(|copy| &copy.backend_path)),
        time(copy.map(|copy| copy.created_at)),
        shown(copy.map(|copy| copy.created_by)),
        flag(copy.map(|copy| copy.staging)),
        flag(copy.map(|copy| copy.partial)),
    ];
    row(&decoded, cells)
}

/// The copy of an encrypted archive whose content hash is not known yet.
fn archive_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BackendLocation::from_bytes(value);
    let (name, copy) = (ArchiveKey::from_bytes(key).ok(), decoded.as_ref().ok());
    let cells = vec![
        shown(name.as_ref().map(|name| name.archive_id)),
        shown(name.as_ref().map(|name| &name.backend)),
        count(copy.map(|copy| copy.blob_size)),
        shown(copy.map(|copy| &copy.storage_bucket)),
        shown(copy.map(|copy| &copy.backend_path)),
        time(copy.map(|copy| copy.created_at)),
    ];
    row(&decoded, cells)
}

fn upload_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = MultipartUpload::from_bytes(value);
    let upload = decoded.as_ref().ok();
    let cells = vec![
        shown(key_ulid(key)),
        shown(upload.map(|upload| &upload.bucket)),
        shown(upload.map(|upload| &upload.key)),
        shown(upload.map(|upload| format!("{:?}", upload.status).to_lowercase())),
        shown(upload.map(|upload| &upload.backend)),
        time(upload.map(|upload| upload.created_at)),
        shown(upload.map(|upload| upload.created_by)),
    ];
    row(&decoded, cells)
}

fn document_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<MetadataRegistryRecord>(value);
    let record = decoded.as_ref().ok();
    let cells = vec![
        shown(record.map(|record| record.group_id)),
        shown(record.map(|record| record.document_id)),
        shown(record.map(|record| &record.document_path)),
        shown(record.map(|record| &record.graph_iri)),
        flag(record.map(|record| record.public)),
        count(record.map(|record| record.holder_node_ids.len() as u64)),
        millis(record.map(|record| record.created_at_ms)),
        millis(record.map(|record| record.updated_at_ms)),
    ];
    row(&decoded, cells)
}

fn job_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = JobRecord::from_bytes(value);
    let job = decoded.as_ref().ok();
    let error = job.and_then(|job| job.last_error.as_ref());
    let cells = vec![
        shown(job_key(key)),
        shown(job.map(|job| job.payload.kind())),
        shown(job.map(|job| job.state.name())),
        shown(job.and_then(|job| job.payload.owner_group())),
        shown(job.map(|job| job.created_by)),
        shown(job.map(|job| job.owner_node_id)),
        millis(job.map(|job| job.created_at_ms)),
        millis(job.map(|job| job.due_at_ms)),
        millis(job.and_then(|job| job.started_at_ms)),
        millis(job.and_then(|job| job.finished_at_ms)),
        count(job.map(|job| u64::from(job.attempts))),
        flag(job.map(|job| job.cancel_requested)),
        shown(error.map(|error| hide_logins(&error.message))),
    ];
    row(&decoded, cells)
}

fn cleanup_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BlobCleanupWork::from_bytes(value);
    let work = decoded.as_ref().ok();
    let copy = work.and_then(BlobCleanupWork::location);
    let name = work.map(|work| match work {
        BlobCleanupWork::DeleteBlob { .. } => "delete_blob",
        BlobCleanupWork::RegisterDht { .. } => "register_dht",
        BlobCleanupWork::ReconcileWrite { .. } => "reconcile_write",
        BlobCleanupWork::ReconcileReservation { .. } => "reconcile_reservation",
        BlobCleanupWork::ReleaseRenamed { .. } => "release_renamed",
        BlobCleanupWork::DropTrail { .. } => "drop_trail",
        BlobCleanupWork::DropClaims { .. } => "drop_claims",
        BlobCleanupWork::ReleasePlanned { .. } => "release_planned",
        BlobCleanupWork::SettleUpload { .. } => "settle_upload",
        BlobCleanupWork::SettleMove { .. } => "settle_move",
        BlobCleanupWork::DropRows { .. } => "drop_rows",
    });
    let cells = vec![
        shown(key_ulid(key)),
        shown(name),
        shown(copy.map(|copy| &copy.backend)),
        shown(copy.map(|copy| &copy.storage_bucket)),
        shown(copy.map(|copy| &copy.backend_path)),
    ];
    row(&decoded, cells)
}

fn reclaim_row(key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = ReclaimCandidate::from_bytes(value);
    let name = ReclaimCandidateKey::from_bytes(key).ok();
    let name = name.as_ref();
    let cells = vec![
        shown(name.map(|name| &name.backend)),
        shown(name.map(|name| encoding_name(&name.encoding))),
        shown(name.map(|name| hex::encode(name.blake3))),
        time(decoded.as_ref().ok().map(|row| row.enqueued_at)),
    ];
    row(&decoded, cells)
}

fn replication_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = BlobJobRecord::from_bytes(value);
    let job = decoded.as_ref().ok();
    let error = job.and_then(|job| job.last_error.as_ref());
    let cells = vec![
        shown(job.map(|job| job.job_id)),
        shown(job.map(|job| &job.input.bucket)),
        shown(job.map(|job| job.input.target_node_id)),
        millis(job.map(|job| job.enqueued_at_ms)),
        millis(job.map(|job| job.due_at_ms)),
        count(job.map(|job| u64::from(job.attempts))),
        shown(error.map(|error| hide_logins(error))),
    ];
    row(&decoded, cells)
}

fn outbox_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<DocumentOutboxRecord>(value);
    let record = decoded.as_ref().ok();
    let event = record.map(|record| String::from_utf8_lossy(record.event.kind()));
    let cells = vec![
        shown(record.map(|record| record.outbox_id)),
        shown(event),
        shown(record.map(|record| record.target.storage_keyspace())),
        shown(record.map(|record| hex::encode(record.target.storage_key()))),
        count(record.map(|record| record.peers.len() as u64)),
        millis(record.map(|record| record.updated_at.saturating_mul(1000))),
    ];
    row(&decoded, cells)
}

fn quarantine_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = SyncQuarantineRecord::from_bytes(value);
    let record = decoded.as_ref().ok();
    let cells = vec![
        shown(record.map(|record| record.identity.topic)),
        shown(record.map(|record| record.identity.actor)),
        count(record.map(|record| record.identity.actor_seq)),
        count(record.map(|record| u64::from(record.identity.position))),
        shown(record.map(|record| hide_logins(&record.reason))),
        millis(record.map(|record| record.quarantined_at_ms)),
        flag(record.map(|record| record.acknowledged)),
    ];
    row(&decoded, cells)
}

fn notice_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = NotificationOutboxRecord::from_bytes(value);
    let notice = decoded.as_ref().ok();
    let cells = vec![
        shown(notice.map(|notice| notice.outbox_id)),
        shown(notice.map(|notice| notice.record.recipient)),
        millis(notice.map(|notice| notice.record.created_at_ms)),
    ];
    row(&decoded, cells)
}

fn materialization_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<MetadataMaterializationRecord>(value);
    let job = decoded.as_ref().ok();
    let cells = vec![
        shown(job.map(|job| job.document_id)),
        shown(job.map(|job| job.event_id)),
        millis(job.map(|job| job.due_at_ms)),
        count(job.map(|job| u64::from(job.attempts))),
        count(job.map(|job| u64::from(job.failures))),
    ];
    row(&decoded, cells)
}

fn parked_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<DeadLetterRecord>(value);
    let parked = decoded.as_ref().ok();
    let cells = vec![
        shown(parked.map(|parked| parked.job.document_id)),
        shown(parked.map(|parked| parked.job.event_id)),
        millis(parked.map(|parked| parked.parked_at_ms)),
        millis(parked.map(|parked| parked.requeue_at_ms)),
        count(parked.map(|parked| u64::from(parked.parks))),
        shown(parked.map(|parked| hide_logins(&parked.last_error))),
    ];
    row(&decoded, cells)
}

fn family_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<OutboxEntry>(value);
    let entry = decoded.as_ref().ok();
    let cells = vec![
        millis(entry.map(|entry| entry.queued_at_ms)),
        count(entry.map(|entry| entry.delivered.len() as u64)),
        count(entry.map(|entry| u64::from(entry.rejections))),
    ];
    row(&decoded, cells)
}

fn timer_row(_key: &[u8], value: &[u8]) -> PlainRow {
    let decoded = postcard::from_bytes::<PersistedTaskTimer>(value);
    let timer = decoded.as_ref().ok();
    // Only the name of the task: its fields may hold a whole audit record.
    let task = timer.map(|timer| {
        let shape = format!("{:?}", timer.key);
        let end = shape.find(|part: char| !part.is_alphanumeric());
        shape[..end.unwrap_or(shape.len())].to_string()
    });
    let cells = vec![
        shown(task),
        millis(timer.map(|timer| timer.due_unix_millis)),
    ];
    row(&decoded, cells)
}

/// The job id inside the key of a job record.
pub(super) fn job_key(key: &[u8]) -> Option<Ulid> {
    key_ulid(key.strip_prefix(RECORD_KEY_PREFIX)?)
}

fn key_ulid(key: &[u8]) -> Option<Ulid> {
    key.try_into().ok().map(Ulid::from_bytes)
}

fn ulid_range(names: &[&str]) -> Option<KeyRange> {
    let id: Ulid = names[0].parse().ok()?;
    Some(KeyRange::exact(id.to_bytes().to_vec()))
}

/// The encoding of a stored copy as one word, equal for a version and its location.
fn encoding_name(encoding: &EncodingClass) -> String {
    match encoding {
        EncodingClass::Raw => "raw".to_string(),
        EncodingClass::Zstd { level } => format!("zstd:{level}"),
        EncodingClass::Pithos { digest } => format!("pithos:{}", hex::encode(digest)),
        EncodingClass::Plain { location } => format!("plain:{location}"),
    }
}

/// A text cell. No database takes a zero byte in a text, so it becomes the replacement mark.
pub(super) fn shown(value: Option<impl Display>) -> Value {
    value.map_or(Value::Null, |value| {
        Value::Text(value.to_string().replace('\0', "\u{fffd}"))
    })
}

fn json(value: Option<impl serde::Serialize>) -> Value {
    shown(value.and_then(|value| serde_json::to_string(&value).ok()))
}

/// A number cell; a value above the range of SQLite integers stays exact as text.
pub(super) fn count(value: Option<u64>) -> Value {
    value.map_or(Value::Null, |value| match i64::try_from(value) {
        Ok(value) => Value::Integer(value),
        Err(_) => Value::Text(value.to_string()),
    })
}

fn flag(value: Option<bool>) -> Value {
    count(value.map(u64::from))
}

/// UTC time in one fixed width, so text order is time order.
fn millis(value: Option<u64>) -> Value {
    let time = value
        .and_then(|value| i64::try_from(value).ok())
        .and_then(DateTime::<Utc>::from_timestamp_millis);
    shown(time.map(|time| time.to_rfc3339_opts(SecondsFormat::Millis, true)))
}

fn time(value: Option<SystemTime>) -> Value {
    let since = value.and_then(|value| value.duration_since(UNIX_EPOCH).ok());
    millis(since.and_then(|since| u64::try_from(since.as_millis()).ok()))
}
