//! Collects a table's unreferenced file versions: expires old snapshots through a fenced commit,
//! protects what live and recently retired metadata reach, and purges the rest under a fence.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::query::{GrantOwner, IcebergInput, QueryOutput, QueryTask};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::listing::ListVersionsItem;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TABLES_PREFIX, TableClass, TableWrite, pointer_key, table_root,
};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::bucket::table::{
    DropRetirementsOperation, HeadRowOperation, ListTablesOperation, RetirementsOperation,
};
use aruna_ops_data::s3::object::delete::DeleteObjectError;
use aruna_ops_data::s3::object::versions::{ListVersionsInput, ListVersionsOperation};
use aruna_ops_data::transfer::unpinned::{
    PurgeOutcome, PurgeVersionsInput, PurgeVersionsOperation,
};
use aruna_runner::driver::drive;
use serde_json::{Value, json};

use super::tables::{apply, metadata, names, pointer, table_path};
use super::{IcebergError, Warehouse, internal};
use crate::error::ServerError;
use crate::routes::storage::query::run_owned;
use crate::server::state::ServerState;

/// The default reader and orphan grace: an append, a schema change or an expiry keeps the
/// files it replaced readable this long. No collection takes less than an hour.
pub(crate) const DEFAULT_GRACE_MS: u64 = 72 * 60 * 60 * 1000;
pub(crate) const MIN_GRACE_MS: u64 = 60 * 60 * 1000;

/// What one collection did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct GcReport {
    pub expired_snapshots: usize,
    pub purged: usize,
    pub pinned: usize,
    pub retained: usize,
}

fn unix_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.map_or(0, |since| since.as_millis() as u64)
}

/// Collects `namespace.table` of `bucket` with the caller's WRITE on the table.
pub(crate) async fn collect(
    (state, auth, token): (&ServerState, &AuthContext, &TokenGrant),
    (bucket, namespace, table): (&str, &str, &str),
    (grace_ms, expire_before_ms): (u64, Option<u64>),
) -> Result<GcReport, ServerError> {
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    let table = (namespace, table);
    collect_in(
        (&warehouse, Some(token)),
        table,
        (grace_ms, expire_before_ms),
    )
    .await
}

/// Collects `namespace.table` of the opened `warehouse`, also one dropped meanwhile; worker reads
/// act with the caller's token, or as the node without one.
async fn collect_in(
    (warehouse, token): (&Warehouse<'_>, Option<&TokenGrant>),
    (namespace, table): (&str, &str),
    (grace_ms, expire_before_ms): (u64, Option<u64>),
) -> Result<GcReport, ServerError> {
    let (state, auth, bucket) = (warehouse.state, warehouse.auth, warehouse.bucket.as_str());
    let namespace = namespace.to_string();
    let (namespace, table) = names(&namespace, table)?;
    let path = table_path(namespace, table);
    warehouse.allow(&path, Permission::WRITE).await?;
    let grace_ms = grace_ms.max(MIN_GRACE_MS);
    let now = unix_ms();
    let mut report = GcReport::default();
    let owner = token.map_or(GrantOwner::Node, |token| GrantOwner::Caller(token.clone()));
    if let (Some(before), Some(token)) = (expire_before_ms, token) {
        let expired = expire(warehouse, token, (namespace, table), before);
        report.expired_snapshots = expired.await?;
    }
    // The pointer head as planned: any commit after this moves it and aborts every delete.
    let pointer_file = pointer_key(namespace, table);
    let head = HeadRowOperation::new(bucket, &pointer_file).map_err(internal)?;
    let context = state.get_ctx();
    let head = drive(head, context.as_ref()).await.map_err(internal)?;
    let mut protected = BTreeSet::new();
    if let Some((_, live)) = pointer(warehouse, namespace, table).await? {
        protected.extend(reached((warehouse, &owner), &path, &live.metadata_location).await?);
    }
    let prefix = format!("{path}/");
    let rows = RetirementsOperation::new(bucket);
    let rows = drive(rows, context.as_ref()).await.map_err(internal)?;
    let ledger = ledger(rows, (namespace, table), (grace_ms, now));
    for location in &ledger.metadata {
        protected.extend(reached((warehouse, &owner), &path, location).await?);
    }
    let lists = ledger
        .lists
        .iter()
        .filter_map(|list| warehouse.key_of(list));
    protected.extend(lists.map(str::to_string));
    let (roots, matured) = (ledger.roots, ledger.matured);
    let items = versions(warehouse, &prefix).await?;
    let keep = Kept {
        pointer: &pointer_file,
        protected: &protected,
        roots: &roots,
    };
    let (candidates, retained) = select(items, &keep, (grace_ms, now));
    report.retained += retained;
    let head_key = BlobHeadKey::new(bucket, &pointer_file)
        .to_bytes()
        .map_err(internal)?;
    let purge = PurgeVersionsOperation::new(PurgeVersionsInput {
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        bucket: bucket.to_string(),
        info: warehouse.info.clone(),
        auth: auth.clone(),
        candidates,
        fences: vec![(BLOB_HEAD_KEYSPACE.to_string(), head_key.into(), head)],
        table: Some(TableWrite {
            class: TableClass::Teardown,
            incarnation: warehouse.registration.incarnation,
        }),
    });
    let outcomes = drive(purge, context.as_ref()).await.map_err(internal)?;
    let mut raced = false;
    for (_, outcome) in &outcomes {
        match outcome {
            PurgeOutcome::Purged => report.purged += 1,
            PurgeOutcome::Pinned => report.pinned += 1,
            PurgeOutcome::Failed(DeleteObjectError::FenceTaken) => raced = true,
            PurgeOutcome::Failed(_) => report.retained += 1,
        }
    }
    if raced {
        return Err(IcebergError::conflict(
            "CommitFailedException",
            "the table changed during the collection; collect again",
        )
        .into());
    }
    // A matured row goes once its objects are purged; the next pass finds none of them.
    let dropped = DropRetirementsOperation::new(matured);
    drive(dropped, context.as_ref()).await.map_err(internal)?;
    Ok(report)
}

/// How often a node collects every table of its table buckets.
pub const SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// Collects every table of this node's table buckets as the node, with the default grace: the
/// live ones, and dropped ones the ledger still names, also after their namespace went.
pub async fn sweep(state: &ServerState) -> usize {
    let auth = AuthContext::new(UserId::nil(state.get_realm_id()), state.get_realm_id());
    let mut collected = 0;
    let mut cursor = None;
    loop {
        let list = ListTablesOperation::new(None, cursor.as_deref());
        let Ok((buckets, next)) = drive(list, state.get_ctx().as_ref()).await else {
            tracing::warn!("The table buckets could not be listed for collection");
            return collected;
        };
        for (bucket, _) in buckets {
            collected += sweep_bucket(state, &auth, &bucket).await;
        }
        match next {
            Some(next) => cursor = Some(next),
            None => return collected,
        }
    }
}

async fn sweep_bucket(state: &ServerState, auth: &AuthContext, bucket: &str) -> usize {
    let Ok(warehouse) = Warehouse::open_system(state, auth, bucket).await else {
        return 0;
    };
    let tables = match swept_tables(&warehouse).await {
        Ok(tables) => tables,
        Err(error) => {
            tracing::warn!(%bucket, error = %error.message, "A table bucket could not be swept");
            return 0;
        }
    };
    let mut collected = 0;
    for (namespace, table) in tables {
        let settings = (DEFAULT_GRACE_MS, None);
        match collect_in((&warehouse, None), (&namespace, &table), settings).await {
            Ok(_) => collected += 1,
            Err(error) => {
                tracing::debug!(%bucket, %namespace, %table, %error, "A table was not collected")
            }
        }
    }
    collected
}

/// Every table folder of the bucket and every table the ledger names.
async fn swept_tables(
    warehouse: &Warehouse<'_>,
) -> Result<BTreeSet<(String, String)>, IcebergError> {
    let mut tables = BTreeSet::new();
    for namespace in warehouse.children(TABLES_PREFIX).await? {
        let folder = format!("{TABLES_PREFIX}{namespace}/");
        for table in warehouse.children(&folder).await? {
            tables.insert((namespace.clone(), table));
        }
    }
    let rows = RetirementsOperation::new(&warehouse.bucket);
    let rows = drive(rows, warehouse.state.get_ctx().as_ref())
        .await
        .map_err(internal)?;
    let entries = rows
        .iter()
        .filter_map(|(_, value)| RetirementEntry::from_row(value).ok());
    tables.extend(entries.map(|entry| (entry.namespace, entry.table)));
    Ok(tables)
}

/// Removes the snapshots committed before `before`, except the current one and those a ref
/// names, through the fenced commit, which retires the replaced metadata file.
async fn expire(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    before: u64,
) -> Result<usize, ServerError> {
    let Some((_, current)) = pointer(warehouse, namespace, table).await? else {
        return Ok(0);
    };
    let document: Value =
        serde_json::from_str(&metadata(warehouse, &current).await?).map_err(internal)?;
    let live = document["current-snapshot-id"].as_i64();
    let refs = document["refs"]
        .as_object()
        .into_iter()
        .flat_map(|refs| refs.values());
    let named: BTreeSet<i64> = refs
        .filter_map(|reference| reference["snapshot-id"].as_i64())
        .collect();
    let snapshots = document["snapshots"].as_array().into_iter().flatten();
    let old = snapshots.filter(|snapshot| {
        snapshot["timestamp-ms"]
            .as_u64()
            .is_some_and(|at| at < before)
    });
    let ids: Vec<i64> = old
        .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
        .filter(|id| Some(*id) != live && !named.contains(id))
        .collect();
    if ids.is_empty() {
        return Ok(0);
    }
    let request = json!({
        "requirements": [{ "type": "assert-table-uuid", "uuid": current.table_uuid }],
        "updates": [{ "action": "remove-snapshots", "snapshot-ids": ids }],
    });
    apply(warehouse, token, (namespace, table), &request).await?;
    Ok(ids.len())
}

/// The keys every snapshot of the metadata at `location` reaches, the metadata file included.
async fn reached(
    (warehouse, owner): (&Warehouse<'_>, &GrantOwner),
    path: &str,
    location: &str,
) -> Result<Vec<String>, ServerError> {
    let task = QueryTask::TableFiles {
        input: IcebergInput {
            bucket: warehouse.bucket.clone(),
            metadata_location: location.to_string(),
            snapshot_id: None,
        },
        all_snapshots: true,
    };
    let scope = (&warehouse.info, warehouse.registration.incarnation);
    let bucket = warehouse.bucket.as_str();
    let root = format!("{path}/");
    let output = run_owned(
        (warehouse.state, warehouse.auth, owner.clone()),
        scope,
        (bucket, &root),
        task,
    );
    let QueryOutput::Files { files } = output.await? else {
        return Err(internal("the worker answered another task").into());
    };
    let keys = files.iter().filter_map(|file| warehouse.key_of(file));
    Ok(keys.map(str::to_string).collect())
}

/// Every version below `prefix`, all pages of them.
async fn versions(
    warehouse: &Warehouse<'_>,
    prefix: &str,
) -> Result<Vec<ListVersionsItem>, ServerError> {
    let (mut key_marker, mut version_id_marker) = (None, None);
    let mut items = Vec::new();
    loop {
        let list = ListVersionsOperation::new(ListVersionsInput {
            bucket: warehouse.bucket.clone(),
            prefix: Some(prefix.to_string()),
            delimiter: None,
            key_marker: key_marker.take(),
            version_id_marker: version_id_marker.take(),
            max_keys: None,
        });
        let page = drive(list, warehouse.state.get_ctx().as_ref())
            .await
            .map_err(internal)?;
        items.extend(page.items);
        if !page.is_truncated {
            return Ok(items);
        }
        (key_marker, version_id_marker) = (page.next_key_marker, page.next_version_marker);
    }
}

/// What the retirement ledger keeps for one table, and its entries whose grace has passed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Ledger {
    /// Replaced metadata in grace: it and everything it reaches stay.
    pub metadata: Vec<String>,
    /// Manifest lists a commit in grace expired.
    pub lists: Vec<String>,
    /// Roots of incarnations dropped in grace, kept whole, also when a purge was requested.
    pub roots: Vec<String>,
    pub matured: Vec<Key>,
}

/// Sorts the ledger rows of `namespace.table`: an entry keeps its files for the grace from
/// the time it was retired, whatever age the files have. A row it cannot read keeps nothing
/// and never matures, so it is never removed unread.
pub(crate) fn ledger(
    rows: Vec<(Key, aruna_core::types::Value)>,
    (namespace, table): (&str, &str),
    (grace_ms, now): (u64, u64),
) -> Ledger {
    let mut ledger = Ledger::default();
    for (key, value) in rows {
        let Ok(entry) = RetirementEntry::from_row(&value) else {
            continue;
        };
        if (entry.namespace.as_str(), entry.table.as_str()) != (namespace, table) {
            continue;
        }
        if now.saturating_sub(entry.retired_at_ms) >= grace_ms {
            ledger.matured.push(key);
            continue;
        }
        match entry.kind {
            RetiredKind::ReplacedMetadata => {
                ledger.metadata.push(entry.metadata_location);
                ledger.lists.extend(entry.removed_manifest_lists);
            }
            RetiredKind::DroppedTable => {
                ledger
                    .roots
                    .push(table_root(namespace, table, &entry.table_uuid));
            }
        }
    }
    ledger
}

/// What a collection keeps whatever its age: the pointer head, the protected keys and every
/// key below a retired root still in grace.
pub(crate) struct Kept<'a> {
    pub pointer: &'a str,
    pub protected: &'a BTreeSet<String>,
    pub roots: &'a [String],
}

/// The versions to purge and how many stay: a version goes once it is older than the grace and
/// nothing keeps it. The current pointer head stays, live or a delete marker, so a dropped
/// table never comes back by promoting an older pointer.
pub(crate) fn select(
    items: Vec<ListVersionsItem>,
    kept: &Kept<'_>,
    (grace_ms, now): (u64, u64),
) -> (Vec<MembershipQuery>, usize) {
    let mut candidates = Vec::new();
    let mut retained = 0;
    for item in items {
        let (key, version_id, latest, created) = match item {
            ListVersionsItem::Version {
                key,
                version_id,
                is_latest,
                created_at,
                ..
            }
            | ListVersionsItem::DeleteMarker {
                key,
                version_id,
                is_latest,
                created_at,
            } => (key, version_id, is_latest, created_at),
        };
        let created = created
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let young = created.as_millis() as u64 + grace_ms > now;
        let keeps = match key == kept.pointer {
            true => latest,
            false => kept.protected.contains(&key),
        };
        let rooted = kept.roots.iter().any(|root| key.starts_with(root.as_str()));
        if keeps || rooted || young {
            retained += 1;
        } else {
            candidates.push(MembershipQuery { key, version_id });
        }
    }
    (candidates, retained)
}

#[cfg(test)]
#[path = "gc_tests.rs"]
mod tests;
