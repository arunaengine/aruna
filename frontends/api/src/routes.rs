//! Builds the REST router from every route family and adds the auth and tracing layers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::auth_middleware;
use crate::error::{ServerError, shape_rejection};
use crate::server::state::ServerState;
use crate::telemetry::request_tracing_middleware;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde_json::json;
use std::sync::Arc;
use utoipa::openapi::OpenApi;
use utoipa_axum::router::OpenApiRouter;

pub use aruna_api_access::routes::*;
pub use aruna_api_core::routes::{inventory, management_relay};
pub use aruna_api_metadata::routes::*;
pub use aruna_api_storage::routes::*;
pub use aruna_api_work::routes::*;

pub fn rest_router(state: Arc<ServerState>) -> Router {
    let (router, _) = rest_api().split_for_parts();
    router
        .layer(from_fn_with_state(state.clone(), json_rejections))
        .layer(from_fn_with_state(
            state.clone(),
            management_relay::relay_middleware,
        ))
        .layer(from_fn_with_state(
            state.clone(),
            crate::features::gate_middleware,
        ))
        .layer(from_fn_with_state(
            state.clone(),
            crate::rate_limit::principal_middleware,
        ))
        .layer(from_fn_with_state(state.clone(), auth_middleware))
        .layer(axum::middleware::from_fn(git::credentials))
        .layer(axum::middleware::from_fn(request_tracing_middleware))
        .layer(axum::middleware::from_fn(crate::object_key::middleware))
        .with_state(state)
}

/// The Iceberg REST catalog, behind the same authentication, limits and tracing as REST.
pub fn iceberg_router(state: Arc<ServerState>) -> Router {
    iceberg::routes()
        .layer(from_fn_with_state(
            state.clone(),
            crate::rate_limit::principal_middleware,
        ))
        .layer(from_fn_with_state(state.clone(), auth_middleware))
        .layer(axum::middleware::from_fn(request_tracing_middleware))
        .with_state(state)
}

/// The co-registered REST operations, merged into `ApiDoc` and served by Swagger UI.
pub fn rest_openapi() -> OpenApi {
    rest_api().into_openapi()
}

/// The single REST source: every route is registered from a `#[utoipa::path]`
/// handler, so the runtime router and the generated document cannot diverge.
fn rest_api() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .merge(applets::router())
        .merge(audit::router())
        .merge(assistant::router())
        .merge(info::router())
        .merge(running_jobs::router())
        .merge(federation::router())
        .merge(federation::export::router())
        .merge(federation::import::router())
        .merge(federation::link::router())
        .merge(federation::login::router())
        .merge(onboarding::router())
        .merge(storage::archive::router())
        .merge(storage::blobs::router())
        .merge(storage::bucket::usage::router())
        .merge(storage::compression::router())
        .merge(storage::bucket::dataset::router())
        .merge(storage::bucket::metadata::router())
        .merge(storage::releases::router())
        .merge(storage::moves::router())
        .merge(storage::nfs::router())
        .merge(storage::vfs_tunnel::router())
        .merge(storage::rename::router())
        .merge(storage::checks::router())
        .merge(storage::encryption::router())
        .merge(storage::abe::router())
        .merge(storage::bucket::keys::router())
        .merge(identifiers::router())
        .merge(drs::router())
        .merge(staging::router())
        .merge(storage::deletion::router())
        .merge(storage::group_backends::router())
        .merge(storage::imports::router())
        .merge(storage::discovery::router())
        .merge(storage::distributed::router())
        .merge(storage::text::router())
        .merge(storage::query::router())
        .merge(storage::tables::router())
        .merge(storage::tabular::router())
        .merge(storage::table_jobs::router())
        .merge(storage::objects::router())
        .merge(storage::organize::router())
        .merge(storage::origin::router())
        .merge(storage::overflow::router())
        .merge(storage::source_edit::router())
        .merge(storage::source_health::router())
        .merge(provenance::router())
        .merge(storage::routing::router())
        .merge(sync::router())
        .merge(sync::quarantine::router())
        .merge(execution::compute::router())
        .merge(storage::connectors::router())
        .merge(access::admin_tokens::router())
        .merge(access::audit::router())
        .merge(access::credentials::router())
        .merge(device::router())
        .merge(execution::device_compute::router())
        .merge(access::groups::router())
        .merge(access::group_join::router())
        .merge(access::group_stats::router())
        .merge(execution::job::session::router())
        .merge(execution::jobs::router())
        .merge(execution::runs::router())
        .merge(execution::workflow::router())
        .merge(execution::automations::router())
        .merge(execution::job::audit::router())
        .merge(metadata::router())
        .merge(git::router())
        .merge(oai::router())
        .merge(pid::router())
        .merge(placement::router())
        .merge(rocrate_import::router())
        .merge(repository::router())
        .merge(repository::links::router())
        .merge(repository::check::router())
        .merge(link_routes::router())
        .merge(node_names::router())
        .merge(notifications::router())
        .merge(webhooks::router())
        .merge(emails::router())
        .merge(email_profile::router())
        .merge(plugins::router())
        .merge(plugin_installs::router())
        .merge(install_changes::router())
        .merge(plugin_runs::router())
        .merge(hooks::router())
        .merge(policies::router())
        .merge(portal::router())
        .merge(features::router())
        .merge(oidc_providers::router())
        .merge(promotion::router())
        .merge(realm_admins::router())
        .merge(search::router())
        .merge(secrets::node::router())
        .merge(secrets::realm::router())
        .merge(secrets::group::router())
        .merge(secrets::user::router())
        .merge(shares::router())
        .merge(access::service_accounts::router())
        .merge(access::sessions::router())
        .merge(execution::tes::router())
        .merge(access::tokens::router())
        .merge(access::users::router())
}

/// Answers a refused query, path or body with the documented error object of the route, and so a
/// write that the storage let fail.
async fn json_rejections(
    State(state): State<Arc<ServerState>>,
    request: Request,
    next: Next,
) -> Response {
    let reads = matches!(*request.method(), Method::GET | Method::HEAD);
    let called = request.uri().path();
    let ga4gh = ["/ga4gh/", "/resolve/"]
        .iter()
        .any(|start| called.starts_with(start));
    let shape = |status: StatusCode, text: String| match status {
        _ if ga4gh => {
            let body = json!({ "status_code": status.as_u16(), "msg": text });
            (status, Json(body)).into_response()
        }
        StatusCode::BAD_REQUEST => ServerError::BadRequestReason(text).into_response(),
        // Without a time to retry after, as the change may be stored.
        StatusCode::SERVICE_UNAVAILABLE => {
            ServerError::Refused(status, "storage_unavailable", text).into_response()
        }
        _ => ServerError::Refused(status, "unsupported_media_type", text).into_response(),
    };
    let context = state.get_ctx();
    let work = next.run(request);
    let (response, fault) = context.storage_handle.watch_request(work).await;
    if !reads
        && response.status() == StatusCode::INTERNAL_SERVER_ERROR
        && let Some(fault) = fault
    {
        return shape(StatusCode::SERVICE_UNAVAILABLE, fault.to_string());
    }
    shape_rejection(response, shape).await
}

#[cfg(test)]
#[path = "management_relay_tests.rs"]
mod management_relay_tests;

#[cfg(test)]
#[path = "relay_routes_tests.rs"]
mod relay_routes_tests;

#[cfg(test)]
#[path = "client_tests.rs"]
mod client_tests;

#[cfg(test)]
#[path = "routes_tests.rs"]
pub(crate) mod tests;
