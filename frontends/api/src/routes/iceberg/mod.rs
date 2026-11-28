//! Serves the Apache Iceberg REST catalog of table buckets under `/iceberg/v1`: the warehouse is
//! the bucket, tables live where the server puts them, and every change is a fenced object write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod collect;
mod config;
mod error;
pub mod finish;
mod namespaces;
pub(crate) mod releases;
mod tables;
mod warehouse;

use std::sync::Arc;

use axum::Router;
use axum::extract::{Extension, FromRequestParts};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::storage_purge::StoragePurgeScope;
use aruna_core::structs::storage::table_bucket::{TABLES_PREFIX, namespace_key};
use aruna_ops_data::s3::bucket::table::ReadTableOperation;
use aruna_runner::driver::drive;

use crate::auth::ValidatedBearer;
use crate::error::{ServerError, ServerResult};
use crate::routes::storage::query::caller_token;
use crate::server::state::ServerState;
use error::{Answer, IcebergError, internal};
pub(crate) use warehouse::sql_input;
use warehouse::{Warehouse, namespace_name};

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

/// Refuses a run that writes any of `buckets` when one is a table bucket.
pub(crate) async fn refuse_tables<'b>(
    state: &ServerState,
    buckets: impl IntoIterator<Item = &'b str>,
) -> ServerResult<()> {
    for bucket in buckets {
        refuse_table(state, bucket).await?;
    }
    Ok(())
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
    for name in warehouse.children(TABLES_PREFIX).await? {
        if warehouse.read(&namespace_key(&name), None).await?.is_some() {
            let message = format!("namespace {name} is live; drop its tables and itself first");
            return Err(refused(message));
        }
    }
    Ok(())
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
