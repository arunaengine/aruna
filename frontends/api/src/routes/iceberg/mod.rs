//! Serves the Apache Iceberg REST catalog of table buckets under `/iceberg/v1`: the warehouse is
//! the bucket, tables live where the server puts them, and every change is a fenced object write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod collect;
mod config;
mod error;
pub(crate) mod import;
mod namespaces;
pub(crate) mod releases;
mod tables;
mod warehouse;

use std::sync::Arc;

use axum::Router;
use axum::extract::{Extension, FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::storage_purge::StoragePurgeScope;
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_runner::driver::drive;

use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ServerError, ServerResult};
use crate::routes::storage::query::caller_token;
use crate::server::state::ServerState;
use error::{Answer, IcebergError, internal};
use warehouse::{Warehouse, namespace_name};
pub(crate) use warehouse::{job_target, sql_input};

/// The token a catalog request validated; worker reads it starts act with it.
pub(crate) struct CallerToken(pub TokenGrant);

impl FromRequestParts<Arc<ServerState>> for CallerToken {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<ServerState>,
    ) -> Result<Self, Self::Rejection> {
        let bearer = Extension::<Option<ValidatedBearer>>::from_request_parts(parts, state).await;
        let bearer = bearer.map_err(IntoResponse::into_response)?.0;
        let token = caller_token(bearer.as_ref());
        token
            .map(Self)
            .map_err(|error| IcebergError::from(error).into_response())
    }
}

/// Refuses a route that writes `bucket` outside the table layout when it is a table bucket:
/// rename, placement successors, imports, sources and compute workspaces or outputs.
pub(crate) async fn refuse_table(state: &ServerState, bucket: &str) -> ServerResult<()> {
    let read = ReadTableOperation::new(bucket);
    let registration = drive(read, state.get_ctx().as_ref()).await;
    match registration.map_err(|error| ServerError::InternalError(error.into()))? {
        None => Ok(()),
        Some(_) => Err(ServerError::Refused(
            axum::http::StatusCode::CONFLICT,
            "table_bucket",
            format!("{bucket} is a table bucket; its tables change through the Iceberg catalog"),
        )),
    }
}

/// Admits a storage purge of a table bucket only for the whole bucket once no namespace is left,
/// so a purge never takes the files of a live table.
pub(crate) async fn refuse_teardown(
    state: &ServerState,
    auth: &AuthContext,
    scope: &StoragePurgeScope,
) -> ServerResult<()> {
    let read = ReadTableOperation::new(scope.bucket());
    let registration = drive(read, state.get_ctx().as_ref()).await;
    if registration
        .map_err(|error| ServerError::InternalError(error.into()))?
        .is_none()
    {
        return Ok(());
    }
    let refused = |message: String| {
        ServerError::Refused(axum::http::StatusCode::CONFLICT, "table_bucket", message)
    };
    if !scope.is_bucket() {
        return Err(refused(
            "a table bucket is purged only as a whole".to_string(),
        ));
    }
    let warehouse = Warehouse::open(state, auth, scope.bucket()).await?;
    let query = warehouse::ListQuery {
        page_size: Some(1),
        ..Default::default()
    };
    let (names, _) = warehouse.children(None, query).await?;
    if let Some(name) = names.first() {
        return Err(refused(format!(
            "namespace {name} is live; drop its tables and itself first"
        )));
    }
    Ok(())
}

/// One catalog page of table bucket `bucket`: its namespaces, or the tables of `namespace`.
pub(crate) async fn catalog_page(
    state: Arc<ServerState>,
    auth: AuthContext,
    (bucket, namespace): (String, Option<String>),
    page_token: Option<String>,
) -> ServerResult<serde_json::Value> {
    let query = Query(warehouse::ListQuery {
        page_token,
        ..Default::default()
    });
    let (state, auth) = (State(state), RealmAuth(auth));
    let listed = match namespace {
        Some(namespace) => tables::list(state, auth, Path((bucket, namespace)), query).await,
        None => namespaces::list(state, auth, Path(bucket), query).await,
    };
    Ok(listed?.0)
}

/// The current metadata of one table as the catalog loads it.
pub(crate) async fn catalog_table(
    state: Arc<ServerState>,
    auth: AuthContext,
    path: (String, String, String),
) -> ServerResult<serde_json::Value> {
    let loaded = tables::load(State(state), RealmAuth(auth), Path(path)).await?;
    Ok(loaded.0)
}

/// The catalog routes, relative to `/iceberg/v1`.
pub fn routes() -> Router<Arc<ServerState>> {
    let namespace = "/{prefix}/namespaces/{namespace}";
    Router::new()
        .route("/config", get(config::config))
        .route(
            "/{prefix}/namespaces",
            get(namespaces::list).post(namespaces::create),
        )
        .route(
            namespace,
            (get(namespaces::load).head(namespaces::exists)).delete(namespaces::drop),
        )
        .route(
            &format!("{namespace}/tables"),
            get(tables::list).post(tables::create),
        )
        .route(
            &format!("{namespace}/tables/{{table}}"),
            (get(tables::load).head(tables::exists))
                .post(tables::commit)
                .delete(tables::drop),
        )
}
