//! Publishes and resolves table releases: a crate at a server-chosen key that pins every current
//! file of a table, its pointer included, so a released snapshot stays readable after expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::replication::{ARUNA_DATA_PREFIX, VersionedObjectArn};
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, TableClass, TablePointer, TableWrite, pointer_key, release_key,
};
use aruna_ops_data::transfer::release::BucketScope;
use aruna_ops_data::transfer::release::publish::{
    PublishError, PublishInput, PublishReleaseOperation, ReleaseSpec,
};
use aruna_runner::driver::{drive, node_routing};
use serde_json::Value;
use ulid::Ulid;

use super::{IcebergError, Warehouse, internal};
use crate::error::ServerError;
use crate::server::state::ServerState;

/// A published table release: the crate version and the snapshot its pinned pointer names.
pub(crate) struct TableRelease {
    pub key: String,
    pub version_id: Ulid,
    pub files: usize,
    pub replayed: bool,
    pub metadata_location: String,
    pub snapshot_id: Option<i64>,
}

/// Labels name a crate key, so they stay one plain path segment.
fn valid_label(label: &str) -> bool {
    (1..=128).contains(&label.len())
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        && !label.starts_with('.')
}

/// Publishes release `label` of `namespace.table` with the caller's own release permissions.
pub(crate) async fn publish(
    state: &ServerState,
    auth: &AuthContext,
    bearer: Option<String>,
    (bucket, namespace, table): (&str, &str, &str),
    spec: ReleaseSpec,
) -> Result<TableRelease, ServerError> {
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    if !valid_label(&spec.label) {
        return Err(
            IcebergError::bad("a release label is letters, digits, `.`, `_` and `-`").into(),
        );
    }
    let path = format!("{TABLES_PREFIX}{namespace}/{table}");
    warehouse.allow(&path, Permission::READ).await?;
    if warehouse
        .read(&pointer_key(namespace, table), None)
        .await?
        .is_none()
    {
        return Err(IcebergError::missing("NoSuchTableException", "no such table").into());
    }
    let key = release_key(namespace, table, &spec.label);
    let label = spec.label.clone();
    let input = PublishInput {
        auth: auth.clone(),
        bearer,
        key: key.clone(),
        spec: ReleaseSpec {
            prefix: format!("{path}/"),
            ..spec
        },
        table: Some(TableWrite {
            class: TableClass::TableRelease,
            incarnation: warehouse.registration.incarnation,
        }),
    };
    let scope = BucketScope {
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        bucket,
        info: &warehouse.info,
    };
    let context = state.get_ctx();
    let publish = PublishReleaseOperation::new(scope, input, node_routing(context.as_ref()));
    let published = drive(publish, context.as_ref())
        .await
        .map_err(|error| match error {
            PublishError::Forbidden(_) => ServerError::Forbidden,
            PublishError::Conflict(reason) => ServerError::Conflict(reason),
            PublishError::Unavailable(reason) => ServerError::ServiceUnavailableReason(reason),
        })?;
    let (pointer, snapshot_id) = released(&warehouse, namespace, table, &label).await?;
    Ok(TableRelease {
        key,
        version_id: published.version_id,
        files: published.files,
        replayed: published.replayed,
        metadata_location: pointer.metadata_location,
        snapshot_id,
    })
}

/// The pointer release `label` pinned and the current snapshot of the metadata it names.
pub(super) async fn released(
    warehouse: &Warehouse<'_>,
    namespace: &str,
    table: &str,
    label: &str,
) -> Result<(TablePointer, Option<i64>), IcebergError> {
    let key = release_key(namespace, table, label);
    warehouse.allow(&key, Permission::READ).await?;
    let missing = || IcebergError::missing("NoSuchReleaseException", format!("no release {label}"));
    let (_, bytes) = warehouse.read(&key, None).await?.ok_or_else(missing)?;
    let document: Value = serde_json::from_slice(&bytes).map_err(internal)?;
    let pointer = pointer_key(namespace, table);
    let graph = document["@graph"].as_array().ok_or_else(missing)?;
    let pinned = graph
        .iter()
        .find(|entity| entity["name"] == pointer.as_str());
    let id = pinned
        .and_then(|entity| entity["@id"].as_str())
        .ok_or_else(missing)?;
    let arn = id.strip_prefix(ARUNA_DATA_PREFIX).ok_or_else(missing)?;
    let arn = VersionedObjectArn::parse(arn).map_err(internal)?;
    let (_, bytes) = warehouse
        .read(&pointer, Some(arn.version))
        .await?
        .ok_or_else(missing)?;
    let pinned = TablePointer::from_json(&bytes).map_err(internal)?;
    let key = warehouse
        .key_of(&pinned.metadata_location)
        .ok_or_else(missing)?;
    let (_, metadata) = warehouse.read(key, None).await?.ok_or_else(missing)?;
    let metadata: Value = serde_json::from_slice(&metadata).map_err(internal)?;
    Ok((pinned, metadata["current-snapshot-id"].as_i64()))
}
