//! Publishes and resolves table releases: a crate at a server-chosen key that pins every current
//! file of a table, its pointer included, so a released snapshot stays readable after expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::query::{IcebergInput, QueryOutput, QueryTask};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, TableClass, TablePointer, TableWrite, pointer_key, release_key, table_root,
};
use aruna_ops_data::transfer::release::publish::{
    PublishError, PublishInput, PublishReleaseOperation, ReleaseSpec,
};
use aruna_ops_data::transfer::release::{BucketScope, pinned_version};
use aruna_ops_identity::auth::error::token_grant;
use aruna_runner::driver::{drive, node_routing};
use serde_json::Value;
use ulid::Ulid;

use super::{IcebergError, Warehouse, internal};
use crate::error::ServerError;
use crate::routes::storage::query::run_reading;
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
    if !valid_label(&spec.label) {
        return Err(
            IcebergError::bad("a release label is letters, digits, `.`, `_` and `-`").into(),
        );
    }
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    let path = format!("{TABLES_PREFIX}{namespace}/{table}");
    warehouse.allow(&path, Permission::READ).await?;
    let pointer_file = pointer_key(namespace, table);
    let Some((head, bytes)) = warehouse.read(&pointer_file, None).await? else {
        return Err(IcebergError::missing("NoSuchTableException", "no such table").into());
    };
    let current = TablePointer::from_json(&bytes).map_err(internal)?;
    // A label names one state for good, and only that state is released under it again.
    match released(&warehouse, namespace, table, &spec.label).await {
        Ok((pinned, _)) if pinned.metadata_location != current.metadata_location => {
            return Err(ServerError::Conflict(format!(
                "release {} exists already with another state of the table; choose another label",
                spec.label
            )));
        }
        Err(error) if error.status != http::StatusCode::NOT_FOUND => return Err(error.into()),
        _ => {}
    }
    // The release pins the pointer at the version read and the files its snapshot reaches.
    let mut exact = BTreeMap::from([(pointer_file, Some(head))]);
    let root = table_root(namespace, table, &current.table_uuid);
    let task = QueryTask::TableFiles {
        input: IcebergInput {
            bucket: bucket.to_string(),
            metadata_location: current.metadata_location.clone(),
            snapshot_id: None,
        },
        all_snapshots: false,
    };
    let scope = (&warehouse.info, warehouse.registration.incarnation);
    let token = bearer.as_deref().ok_or(ServerError::Unauthorized)?;
    let token = token_grant(token).map_err(|_| ServerError::Unauthorized)?;
    let output = run_reading((state, auth, &token), scope, (bucket, &root), task).await?;
    let QueryOutput::Files { files } = output else {
        return Err(internal("the worker answered another task").into());
    };
    for file in &files {
        let key = warehouse.key_of(file).filter(|key| key.starts_with(&root));
        let key = key.ok_or_else(|| internal("a reached file lies outside the table"))?;
        exact.insert(key.to_string(), None);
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
        exact: Some(exact),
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
            PublishError::Forbidden(reason) => ServerError::Refused(
                http::StatusCode::FORBIDDEN,
                "release_forbidden",
                reason.to_string(),
            ),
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
    // A crate that names no pointer is no table release; a malformed crate is the node's fault.
    let arn = pinned_version(&document, &pointer).map_err(internal)?;
    let arn = arn.ok_or_else(missing)?;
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
