//! Creates, reads, lists and drops the namespaces of a table bucket: each is a `_namespace.json`
//! whose changes and every table create in it advance the namespace marker they guard on.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::table_bucket::{TABLES_PREFIX, namespace_key};
use aruna_ops_data::s3::bucket::catalog::{
    CatalogError, CreateTableOperation, DropNamespaceOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::tables::{catalog_error, no_namespace};
use super::warehouse::ListQuery;
use super::{Answer, IcebergError, Warehouse, internal, namespace_name};
use crate::auth::RealmAuth;
use crate::server::state::ServerState;

#[derive(Debug, Deserialize)]
pub(super) struct CreateNamespace {
    namespace: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

/// The body of `_namespace.json`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct NamespaceFile {
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

pub(super) async fn create(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(prefix): Path<String>,
    Json(request): Json<CreateNamespace>,
) -> Answer<Json<serde_json::Value>> {
    let namespace = namespace_name(&request.namespace)?;
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::WRITE)
        .await?;
    let created = create_marker(&warehouse, namespace, request.properties.clone()).await?;
    created.map_err(|error| match error {
        // A namespace drop or create that moved the marker first: the name may be free now.
        CatalogError::Raced => IcebergError::conflict(
            "AlreadyExistsException",
            format!("namespace {namespace} changed meanwhile; retry"),
        ),
        error => catalog_error(error),
    })?;
    Ok(Json(serde_json::json!({
        "namespace": [namespace],
        "properties": request.properties,
    })))
}

/// Creates the marker of `namespace` with `properties`; a refused create is answered as it is.
pub(super) async fn create_marker(
    warehouse: &Warehouse<'_>,
    namespace: &str,
    properties: BTreeMap<String, String>,
) -> Answer<Result<(), CatalogError>> {
    let bytes = serde_json::to_vec(&NamespaceFile { properties }).map_err(internal)?;
    let key = namespace_key(namespace);
    let put = warehouse.prepare(&key, bytes).await?;
    let create = CreateTableOperation::namespace((&warehouse.bucket, namespace), put);
    match drive(create, warehouse.state.get_ctx().as_ref()).await {
        Ok(stored) => {
            warehouse.finish(&key, &stored).await;
            Ok(Ok(()))
        }
        Err(error) => Ok(Err(error)),
    }
}

pub(super) async fn list(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(prefix): Path<String>,
    Query(query): Query<ListQuery>,
) -> Answer<Json<serde_json::Value>> {
    let parent = query.parent.as_ref().filter(|parent| !parent.is_empty());
    let parent = (parent.map(|parent| namespace_name(std::slice::from_ref(parent)))).transpose()?;
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    if let Some(parent) = parent {
        warehouse.require_namespace(parent).await?;
        return Ok(Json(serde_json::json!({ "namespaces": [] })));
    }

    warehouse.allow(TABLES_PREFIX, Permission::READ).await?;
    let (names, token) = warehouse.children(None, query).await?;
    let namespaces: Vec<_> = names.into_iter().map(|name| [name]).collect();
    let mut body = serde_json::json!({ "namespaces": namespaces });
    if let Some(token) = token {
        body["next-page-token"] = token.into();
    }
    Ok(Json(body))
}

pub(super) async fn load(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<Json<serde_json::Value>> {
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
        .await?;
    let Some((_, bytes)) = warehouse.read(&namespace_key(namespace), None).await? else {
        return Err(no_namespace(namespace));
    };
    let file: NamespaceFile = serde_json::from_slice(&bytes).map_err(internal)?;
    Ok(Json(serde_json::json!({
        "namespace": [namespace],
        "properties": file.properties,
    })))
}

pub(super) async fn exists(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<StatusCode> {
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
        .await?;
    match warehouse.read(&namespace_key(namespace), None).await? {
        Some(_) => Ok(StatusCode::NO_CONTENT),
        None => Err(no_namespace(namespace)),
    }
}

/// Drops an empty namespace. The marker read first guards the delete, so a table created
/// meanwhile fails the drop, and a create after it finds no namespace.
pub(super) async fn drop(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<StatusCode> {
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::WRITE)
        .await?;
    let Some((head, _)) = warehouse.read(&namespace_key(namespace), None).await? else {
        return Err(no_namespace(namespace));
    };
    let delete = warehouse.delete(&namespace_key(namespace), head);
    let scope = (prefix.as_str(), warehouse.info.group_id);
    let dropped = DropNamespaceOperation::new(scope, namespace, delete);
    match drive(dropped, state.get_ctx().as_ref()).await {
        Ok(_) => Ok(StatusCode::NO_CONTENT),
        Err(CatalogError::Raced) => Err(IcebergError::conflict(
            "NamespaceNotEmptyException",
            format!("namespace {namespace} changed while it was dropped"),
        )),
        Err(error) => Err(catalog_error(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::distributed::{BUCKET, node_state, write};
    use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::storage::table_bucket::{TableBucket, TablePointer, pointer_key};

    // Only a caller who may read an ordinary bucket learns that it holds no tables.
    #[tokio::test]
    async fn hides_bucket_kind() {
        let node = node_state().await;
        let listed = async |caller: &AuthContext, parent: Option<&str>| {
            let query = ListQuery {
                parent: parent.map(str::to_string),
                ..Default::default()
            };
            let auth = RealmAuth(caller.clone());
            let listed = list(
                State(node.state.clone()),
                auth,
                Path(BUCKET.into()),
                Query(query),
            );
            listed.await.map(|_| ()).map_err(|error| error.status)
        };
        let ordinary = listed(&node.owner, None).await;
        assert_eq!(ordinary, Err(StatusCode::BAD_REQUEST));
        let asked = [
            (None, StatusCode::FORBIDDEN),
            (Some("alpha"), StatusCode::FORBIDDEN),
            (Some("No Name"), StatusCode::BAD_REQUEST),
        ];
        for (parent, status) in asked {
            assert_eq!(listed(&node.stranger, parent).await, Err(status));
        }
        let registration = TableBucket {
            incarnation: 0,
            created_at_ms: 1,
            created_by: node.owner.user_id,
        };
        let row = registration.to_bytes().unwrap();
        write(&node.state, TABLE_BUCKET_KEYSPACE, BUCKET.into(), row).await;
        assert_eq!(listed(&node.owner, None).await, Ok(()));
        for (parent, status) in asked {
            assert_eq!(listed(&node.stranger, parent).await, Err(status));
        }
    }

    #[tokio::test]
    async fn pages_catalog_children() {
        let node = node_state().await;
        let registration = TableBucket {
            incarnation: 0,
            created_at_ms: 1,
            created_by: node.owner.user_id,
        };
        write(
            &node.state,
            TABLE_BUCKET_KEYSPACE,
            BUCKET.into(),
            registration.to_bytes().unwrap(),
        )
        .await;
        let warehouse = Warehouse::open(&node.state, &node.owner, BUCKET)
            .await
            .unwrap();
        let pointer = TablePointer {
            table_uuid: "id".into(),
            format_version: 2,
            sequence_number: 0,
            metadata_location: "s3://lake/metadata".into(),
            updated_at_ms: 1,
        };
        for name in ["alpha", "beta"] {
            warehouse
                .store(&namespace_key(name), b"{}".to_vec(), |op| op)
                .await
                .unwrap();
            warehouse
                .store(
                    &pointer_key("alpha", name),
                    pointer.to_json().unwrap(),
                    |op| op,
                )
                .await
                .unwrap();
        }
        let namespaces = async |query| {
            list(
                State(node.state.clone()),
                RealmAuth(node.owner.clone()),
                Path(BUCKET.into()),
                Query(query),
            )
            .await
        };
        let tables = async |query| {
            super::super::tables::list(
                State(node.state.clone()),
                RealmAuth(node.owner.clone()),
                Path((BUCKET.into(), "alpha".into())),
                Query(query),
            )
            .await
        };
        let parent = |name: &str| ListQuery {
            parent: Some(name.into()),
            ..Default::default()
        };
        assert_eq!(
            namespaces(parent("alpha")).await.unwrap().0["namespaces"],
            serde_json::json!([])
        );
        assert_eq!(
            namespaces(parent("missing")).await.unwrap_err().status,
            StatusCode::NOT_FOUND
        );
        let denied = list(
            State(node.state.clone()),
            RealmAuth(node.stranger),
            Path(BUCKET.into()),
            Query(parent("alpha")),
        )
        .await
        .unwrap_err();
        assert_eq!(denied.status, StatusCode::FORBIDDEN);
        let page = |token| ListQuery {
            page_size: Some(1),
            page_token: token,
            parent: None,
        };
        for table in [false, true] {
            let listing = async |query| {
                if table {
                    tables(query).await
                } else {
                    namespaces(query).await
                }
            };
            let first = listing(page(None)).await.unwrap().0;
            let cursor = first["next-page-token"].as_str().unwrap().to_string();
            let second = listing(page(Some(cursor))).await.unwrap().0;
            for (response, expected) in [(first, "alpha"), (second.clone(), "beta")] {
                if table {
                    assert_eq!(
                        response["identifiers"],
                        serde_json::json!([{"namespace": ["alpha"], "name": expected}])
                    );
                } else {
                    assert_eq!(response["namespaces"], serde_json::json!([[expected]]));
                }
            }
            assert!(second.get("next-page-token").is_none());
        }
    }
}
