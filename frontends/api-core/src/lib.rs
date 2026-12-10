//! Crate root for the shared parts of the node transports: server state, auth, errors, limits,
//! downloads, metadata models and the route helpers every API crate uses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![expect(
    clippy::result_large_err,
    reason = "route errors keep their detail inline; boxing it would allocate on every error"
)]

pub mod access_errors;
pub mod auth;
pub mod cors;
pub mod csp;
pub mod download;
pub mod egress;
pub mod error;
pub mod features;
pub mod forwarded;
pub mod https;
pub mod job_service;
pub mod jobs;
pub mod lookup;
pub mod metadata;
pub mod metadata_errors;
pub mod monitoring;
pub mod object_key;
pub mod openapi;
pub mod rate_limit;
pub mod routes;
pub mod storage_errors;
pub mod telemetry;
pub mod work_errors;

#[cfg(any(test, feature = "test-hooks"))]
pub mod tests;

/// The shared server state.
pub mod server {
    pub mod state;
}
