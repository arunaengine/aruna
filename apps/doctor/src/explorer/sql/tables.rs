//! Lists the tables and views of a database and decodes the cells of their rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cell::OnceCell;
use std::collections::BTreeSet;

use aruna_core::keyspaces::{APPLIED_OPS_KEYSPACE, JOB_KEYSPACE, USER_KEYSPACE};
use aruna_core::user::id::UserId;
use rusqlite::types::Value;
use serde_json::Value as Json;
use ulid::Ulid;

use super::columns::{
    Column, PLAIN_TABLES, PlainRow, PlainTable, Seek, count, job_key, number, shown, text,
};
use super::secrets::{hidden_reason, hide_secrets};
use crate::explorer::commands::defined_keyspaces;
use crate::explorer::decode::decode_entry;
use crate::explorer::present::{DecodedField, DecodedValue};
use crate::explorer::reader::{KeyRange, Reader, StoredPair};

/// The columns every table has after its plain ones: first those that decode the row, in the order
/// of [`StoredRow::decoded`], then [`VALUE_BYTES`] and [`KEY_HEX`].
const COMMON: [Column; 8] = [
    text("key"),
    text("value"),
    text("status"),
    detail(text("problem")),
    detail(text("value_type")),
    detail(text("value_hex")),
    detail(number("value_bytes")),
    detail(text("key_hex")),
];
const VALUE_BYTES: usize = 6;
const KEY_HEX: usize = 7;

/// The view of current objects, all versions and queue lengths. They read plain columns only, in
/// SQL that PostgreSQL runs too, so an export carries them.
pub(super) const VIEWS: &[View] = &[
    View {
        name: "objects",
        sources: &[
            "blob_heads",
            "blob_versions",
            "blob_locations",
            "pending_locations",
        ],
        columns: "bucket, object_key, version_id, state, size, blake3, backend, created_at, \
                  created_by",
        sql: "SELECT h.bucket, h.object_key, h.version_id, \
              COALESCE(v.state, 'version missing') AS state, \
              COALESCE(v.source_size, l.size, p.size) AS size, \
              v.blake3, v.backend, v.created_at, v.created_by \
              FROM blob_heads h \
              LEFT JOIN blob_versions v ON v.bucket = h.bucket \
              AND v.object_key = h.object_key AND v.version_id = h.version_id \
              LEFT JOIN blob_locations l ON l.blake3 = v.blake3 \
              AND l.encoding = v.encoding AND l.backend = v.backend \
              LEFT JOIN pending_locations p ON p.archive_id = v.archive_id \
              AND p.backend = v.backend \
              WHERE COALESCE(v.state, 'version missing') <> 'deleted'",
    },
    View {
        name: "object_versions",
        sources: &["blob_versions", "blob_locations", "pending_locations"],
        columns: "bucket, object_key, version_id, state, size, blake3, backend, path, \
                  created_at, created_by",
        sql: "SELECT v.bucket, v.object_key, v.version_id, v.state, \
              COALESCE(v.source_size, l.size, p.size) AS size, v.blake3, v.backend, \
              COALESCE(l.path, p.path) AS path, v.created_at, v.created_by \
              FROM blob_versions v \
              LEFT JOIN blob_locations l ON l.blake3 = v.blake3 \
              AND l.encoding = v.encoding AND l.backend = v.backend \
              LEFT JOIN pending_locations p ON p.archive_id = v.archive_id \
              AND p.backend = v.backend",
    },
    View {
        name: "queues",
        sources: QUEUES,
        columns: "queue, waiting",
        sql: "",
    },
];

/// The keyspaces the `queues` view counts.
const QUEUES: &[&str] = &[
    "blob_pending_cleanups",
    "blob_reclaim_candidates",
    "blob_replication_jobs",
    "blob_live_replication_obligations",
    "document_sync_outbox",
    "document_applied_sync",
    "sync_quarantine",
    "admin_waiting_events",
    "notification_outbox",
    "notification_watch_outbox",
    "metadata_materialization_jobs",
    "metadata_materialization_dead_letters",
    "metadata_graph_prune_jobs",
    "reference_metadata_refresh_jobs",
    "job_family_outbox",
    "job_family_pending",
    "plugin_outbox",
    "plugin_queue",
    "repository_link_queue",
    "sync_upload_outbox",
    "storage_check_queue",
    "coverage_count_queue",
    "compression_migration_queue",
    "encryption_transition_queue",
    "source_connector_prune_queue",
    "staging_directory_queue",
];

/// A named query over plain columns.
pub(super) struct View {
    pub(super) name: &'static str,
    /// The tables it reads; an export with the view takes them along.
    pub(super) sources: &'static [&'static str],
    pub(super) columns: &'static str,
    sql: &'static str,
}

impl View {
    pub(super) fn create_sql(&self) -> String {
        let query = if self.sql.is_empty() {
            let counts = (self.sources.iter())
                .map(|name| format!("SELECT '{name}' AS queue, COUNT(*) AS waiting FROM {name}"));
            counts.collect::<Vec<_>>().join(" UNION ALL ")
        } else {
            self.sql.to_string()
        };
        format!("CREATE VIEW {} AS {query}", quoted(self.name))
    }
}

/// One keyspace as a table.
pub(super) struct Table {
    pub(super) name: String,
    /// Whether the database has the keyspace; a table without one is empty.
    pub(super) stored: bool,
    pub(super) hidden: Option<&'static str>,
    plain: Option<&'static PlainTable>,
}

impl Table {
    /// The plain columns, then the common ones.
    pub(super) fn columns(&self) -> impl Iterator<Item = Column> {
        let plain = self.plain_columns();
        // A table with plain columns already names its key and value there.
        let named = !plain.is_empty();
        let common = COMMON.into_iter().map(move |column| Column {
            detail: column.detail || (named && column.name != "status"),
            ..column
        });
        plain.iter().copied().chain(common)
    }

    pub(super) fn plain_columns(&self) -> &'static [Column] {
        self.plain.map_or(&[], |plain| plain.columns)
    }

    pub(super) fn seeks(&self) -> &'static [Seek] {
        self.plain.map_or(&[], |plain| plain.seeks)
    }

    pub(super) fn position(&self, name: &str) -> Option<usize> {
        self.columns().position(|column| column.name == name)
    }
}

/// Every keyspace of this release and every other one the database has, by name.
pub(super) fn list_tables(reader: &Reader) -> Vec<Table> {
    let stored: BTreeSet<&str> = reader.keyspaces().collect();
    let names: BTreeSet<&str> = stored.iter().copied().chain(defined_keyspaces()).collect();
    let tables = names.into_iter().map(|name| Table {
        name: name.to_string(),
        stored: stored.contains(name),
        hidden: hidden_reason(name),
        plain: (PLAIN_TABLES.iter()).find(|plain| plain.keyspace == name),
    });
    tables.collect()
}

/// A stored row; its parts are decoded when a column first asks for them.
pub(super) struct StoredRow {
    key: Vec<u8>,
    value: Vec<u8>,
    plain: OnceCell<PlainRow>,
    decoded: OnceCell<[Value; VALUE_BYTES]>,
}

impl StoredRow {
    pub(super) fn new((key, value): StoredPair) -> Self {
        Self {
            key,
            value,
            plain: OnceCell::new(),
            decoded: OnceCell::new(),
        }
    }

    /// The cell at `index` of the columns of `table`.
    pub(super) fn cell(&self, table: &Table, index: usize) -> Value {
        let cell = match index.checked_sub(table.plain_columns().len()) {
            None => self.plain(table).and_then(|plain| plain.cells.get(index)),
            Some(VALUE_BYTES) => return count(Some(self.value.len() as u64)),
            Some(KEY_HEX) => return shown(Some(hex::encode(&self.key))),
            Some(index) => self.decoded(table).get(index),
        };
        cell.cloned().unwrap_or(Value::Null)
    }

    fn plain(&self, table: &Table) -> Option<&PlainRow> {
        let read = table.plain?.read;
        Some(self.plain.get_or_init(|| read(&self.key, &self.value)))
    }

    fn decoded(&self, table: &Table) -> &[Value; VALUE_BYTES] {
        self.decoded.get_or_init(|| {
            let entry = decode_entry(&table.name, &self.key, &self.value);
            let key = readable_key(&table.name, &self.key, entry.key);
            let value = self.describe(table, entry.value);
            let hex = (table.hidden.is_none() && !value.hid).then(|| hex::encode(&self.value));
            [
                shown(Some(key)),
                shown(value.json),
                shown(Some(value.status)),
                shown(value.problem),
                shown(value.kind),
                shown(hex),
            ]
        })
    }

    fn describe(&self, table: &Table, value: DecodedValue) -> Decoded {
        let DecodedValue::Raw { decode_error, .. } = value else {
            return Decoded::known(value);
        };
        if let Some(plain) = self.plain(table) {
            return match &plain.error {
                None => Decoded::named(table.plain_columns(), &plain.cells),
                Some(error) => Decoded::unreadable(table, error),
            };
        }
        match decode_error {
            _ if self.value.is_empty() => Decoded::bare("empty", None),
            // The explorer labels these rows with a text, which is no error.
            Some(error) if table.name != APPLIED_OPS_KEYSPACE => Decoded::unreadable(table, &error),
            _ => {
                let problem = "this release has no decoder for the row";
                Decoded::bare("not decoded", Some(problem.to_string()))
            }
        }
    }
}

/// The value of a row as JSON, or the reason it has none.
struct Decoded {
    json: Option<String>,
    kind: Option<String>,
    status: &'static str,
    problem: Option<String>,
    /// A secret inside the value was hidden, so its bytes stay hidden too.
    hid: bool,
}

impl Decoded {
    fn known(value: DecodedValue) -> Self {
        let mut json = match serde_json::to_value(value) {
            Ok(json) => json,
            Err(error) => return Self::bare("unreadable", Some(error.to_string())),
        };
        let mut kind = None;
        if let Some(fields) = json.as_object_mut() {
            kind = fields
                .remove("type")
                .and_then(|kind| kind.as_str().map(str::to_string));
            if fields.len() == 1
                && let Some(data) = fields.remove("data")
            {
                json = data;
            }
        }
        let hid = hide_secrets(&mut json);
        Self {
            json: Some(json.to_string()),
            kind,
            status: "decoded",
            problem: None,
            hid,
        }
    }

    /// The plain cells as one object, for a row only this module decodes.
    fn named(columns: &[Column], cells: &[Value]) -> Self {
        let fields = columns.iter().zip(cells).map(|(column, cell)| {
            let cell = match cell {
                Value::Integer(value) => Json::from(*value),
                Value::Text(value) => Json::from(value.as_str()),
                _ => Json::Null,
            };
            (column.name.to_string(), cell)
        });
        Self {
            json: Some(Json::Object(fields.collect()).to_string()),
            ..Self::bare("decoded", None)
        }
    }

    /// A decoder may quote the bytes it refuses, so a hidden table names no detail.
    fn unreadable(table: &Table, error: &str) -> Self {
        let problem = match table.hidden {
            None => error.to_string(),
            Some(reason) => format!("the value does not decode; its bytes stay hidden: {reason}"),
        };
        Self::bare("unreadable", Some(problem))
    }

    fn bare(status: &'static str, problem: Option<String>) -> Self {
        Self {
            json: None,
            kind: None,
            status,
            problem,
            hid: false,
        }
    }
}

/// Quotes a name for SQL.
pub(super) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The ranges a readable key can stand for, one per simple form it can have. A key in another
/// form, as one of several parts, is found by a full scan only.
pub(super) fn key_ranges(key: &str) -> Vec<KeyRange> {
    let mut keys = vec![key.as_bytes().to_vec()];
    keys.extend(key.parse::<Ulid>().map(|id| id.to_bytes().to_vec()));
    keys.extend(UserId::from_string(key).map(|user| user.to_storage_key()));
    keys.extend(hex::decode(key));
    keys.into_iter().map(KeyRange::exact).collect()
}

/// The key as text: the known form of the keyspace, else its own text, a ULID or hex.
fn readable_key(keyspace: &str, key: &[u8], decoded: DecodedField) -> String {
    let own = match keyspace {
        USER_KEYSPACE => UserId::from_storage_key(key).ok().map(|id| id.to_string()),
        JOB_KEYSPACE => job_key(key).map(|id| id.to_string()),
        _ => None,
    };
    if let Some(own) = own {
        return own;
    }
    let text = std::str::from_utf8(key).ok();
    let text = text.filter(|text| !text.is_empty() && !text.contains(char::is_control));
    if let DecodedField::Raw { hex } = decoded {
        let id = || Some(Ulid::from_bytes(key.try_into().ok()?).to_string());
        return text.map(str::to_string).or_else(id).unwrap_or(hex);
    }
    let Ok(Json::Object(mut parts)) = serde_json::to_value(decoded) else {
        return hex::encode(key);
    };
    parts.remove("format");
    match (parts.remove("value"), text) {
        (Some(Json::String(decoded)), _) => decoded,
        // Such as `bucket/object`, which reads better than its parts.
        (_, Some(text)) => text.to_string(),
        (Some(value), None) => value.to_string(),
        (None, None) => Json::Object(parts).to_string(),
    }
}

const fn detail(column: Column) -> Column {
    Column {
        detail: true,
        ..column
    }
}
