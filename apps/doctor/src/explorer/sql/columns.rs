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
    NOTIFICATION_OUTBOX_KEYSPACE, REALM_CONFIG_KEYSPACE, REPLICATION_JOB_KEYSPACE,
    S3_BUCKET_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_QUARANTINE_KEYSPACE, TASK_TIMER_KEYSPACE,
    UPLOAD_KEYSPACE, USER_KEYSPACE,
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
    BackendLocation, BlobCleanupWork, BlobHeadKey, BlobLocationKey, BlobVersion, BlobVersionState,
    BucketInfo, CurrentVersionPointer, VersionKey,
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

