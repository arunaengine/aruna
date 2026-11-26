//! Serves the Apache Iceberg REST catalog of table buckets under `/iceberg/v1`: the warehouse is
//! the bucket, tables live where the server puts them, and every change is a fenced object write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod config;
mod error;
mod namespaces;
pub(crate) mod releases;
mod tables;
mod warehouse;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;

use crate::server::state::ServerState;
use error::{Answer, IcebergError, internal};
pub(crate) use warehouse::sql_input;
use warehouse::{Warehouse, namespace_name};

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
