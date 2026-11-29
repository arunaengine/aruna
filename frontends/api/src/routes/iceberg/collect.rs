//! Collects a table's unreferenced file versions for a caller: expires old snapshots through a
//! fenced commit first, then runs the collection with the caller's token.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_ops_data::transfer::collect::{
    CollectError, CollectReport, CollectTable, CollectTableOperation,
};
use aruna_runner::driver::drive;
use serde_json::{Value, json};

use super::tables::{TableRead, apply_at, metadata, names, pointer, table_path};
use super::{IcebergError, Warehouse, internal};
use crate::error::ServerError;
use crate::server::state::ServerState;

/// What one collection did, and the snapshots it expired first.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TableCollected {
    pub expired_snapshots: usize,
    pub report: CollectReport,
}

/// Collects `namespace.table` of `bucket` with the caller's WRITE on the table.
pub(crate) async fn collect(
    (state, auth, token): (&ServerState, &AuthContext, &TokenGrant),
    (bucket, namespace, table): (&str, &str, &str),
    (grace_ms, expire_before_ms): (u64, Option<u64>),
) -> Result<TableCollected, ServerError> {
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    let namespace = namespace.to_string();
    let (namespace, table) = names(&namespace, table)?;
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    let mut collected = TableCollected::default();
    if let Some(before) = expire_before_ms {
        let expired = expire(&warehouse, token, (namespace, table), before);
        collected.expired_snapshots = expired.await?;
    }
    let collect = CollectTableOperation::new(
        warehouse.scope(token),
        CollectTable {
            namespace: namespace.to_string(),
            table: table.to_string(),
            grace_ms,
            ids: (state.get_realm_id(), state.get_node_id()),
        },
    );
    let report = drive(collect, state.get_ctx().as_ref()).await;
    collected.report = report.map_err(|error| match error {
        CollectError::Raced => ServerError::from(IcebergError::conflict(
            "CommitFailedException",
            "the table changed during the collection; collect again",
        )),
        CollectError::Retry(reason) => ServerError::ServiceUnavailableReason(reason),
        error => internal(error).into(),
    })?;
    Ok(collected)
}

/// How often an expiry selects again after the table changed under it.
const EXPIRE_TRIES: usize = 3;

/// Removes the snapshots committed before `before`, except the current one and those a ref
/// names, through the fenced commit, which retires the replaced metadata file. The commit
/// builds on the pointer the selection read, so a ref added meanwhile selects again.
async fn expire(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    before: u64,
) -> Result<usize, ServerError> {
    for _ in 0..EXPIRE_TRIES {
        let Some((head, current)) = pointer(warehouse, namespace, table).await? else {
            return Ok(0);
        };
        let metadata = metadata(warehouse, &current).await?;
        let document: Value = serde_json::from_str(&metadata).map_err(internal)?;
        let ids = expired(&document, before);
        if ids.is_empty() {
            return Ok(0);
        }
        let request = json!({
            "requirements": [{ "type": "assert-table-uuid", "uuid": current.table_uuid }],
            "updates": [{ "action": "remove-snapshots", "snapshot-ids": ids }],
        });
        let read = TableRead {
            head,
            current,
            before: metadata,
        };
        match apply_at(warehouse, token, (namespace, table), read, &request).await {
            Ok(_) => return Ok(ids.len()),
            Err(error) if error.status == axum::http::StatusCode::CONFLICT => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(IcebergError::conflict(
        "CommitFailedException",
        "the table kept changing during the snapshot expiry; collect again",
    )
    .into())
}

/// The snapshots of `document` committed before `before`, but the current one and those a
/// ref names.
fn expired(document: &Value, before: u64) -> Vec<i64> {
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
    old.filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
        .filter(|id| Some(*id) != live && !named.contains(id))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refs_keep_snapshots() {
        // Only old snapshots go that are neither current nor named by a branch or a tag.
        let document = json!({
            "current-snapshot-id": 3,
            "refs": { "main": { "snapshot-id": 3 }, "audit": { "snapshot-id": 1 } },
            "snapshots": [
                { "snapshot-id": 1, "timestamp-ms": 10 },
                { "snapshot-id": 2, "timestamp-ms": 10 },
                { "snapshot-id": 3, "timestamp-ms": 10 },
                { "snapshot-id": 4, "timestamp-ms": 90 },
            ],
        });
        assert_eq!(expired(&document, 50), [2]);
    }
}
