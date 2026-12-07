//! Documents the shared error responses that route handlers name in their OpenAPI annotations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::ErrorResponse;
use utoipa::IntoResponses;

/// The failures of a management call that a node relays when it is not a management node.
#[derive(IntoResponses)]
#[allow(
    dead_code,
    reason = "only documents responses; handlers return ServerError"
)]
pub enum RelayErrors {
    #[response(
        status = 502,
        description = "A relayed call failed after the management node may already have applied it; code `relay_failed`"
    )]
    Failed(ErrorResponse),
    #[response(
        status = 503,
        description = "Storage cleanup capacity exhausted, or no management node was reachable to serve the relayed call; code `no_management_node`"
    )]
    Unreachable(ErrorResponse),
}

/// The device plane refusals: a caller who is not the enrolled user, or no realm configuration yet.
#[derive(IntoResponses)]
#[allow(
    dead_code,
    reason = "only documents responses; handlers return ServerError"
)]
pub enum DeviceErrors {
    #[response(
        status = 403,
        description = "The caller is not the user this device is enrolled for"
    )]
    NotOwner(ErrorResponse),
    #[response(
        status = 503,
        description = "The realm configuration has not reached this device yet"
    )]
    NoConfig(ErrorResponse),
}
