//! Route helpers every route crate shares: the management relay, member relays, inventory
//! queries and handlers registered under a runtime template.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::server::state::ServerState;
use std::sync::Arc;
use utoipa::openapi::Components;
use utoipa_axum::router::{OpenApiRouter, UtoipaMethodRouter};

pub mod inventory;
pub mod management_relay;
pub mod relay;

/// Registers documented handlers under a runtime template that differs from the
/// documented path. Catch-all ids and the TES `:cancel` suffix use it; all are
/// asserted by `preserves_route_inventory`.
pub fn routes_at(
    mut router: OpenApiRouter<Arc<ServerState>>,
    path: &str,
    (schemas, paths, method_router): UtoipaMethodRouter<Arc<ServerState>>,
) -> OpenApiRouter<Arc<ServerState>> {
    let api = router.get_openapi_mut();
    for (documented, item) in paths.paths {
        match api.paths.paths.get_mut(&documented) {
            Some(existing) => existing.merge_operations(item),
            None => {
                api.paths.paths.insert(documented, item);
            }
        }
    }
    api.components
        .get_or_insert_with(Components::new)
        .schemas
        .extend(schemas);
    router.route(path, method_router)
}
