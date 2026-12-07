//! Crate root for the node transports: composes REST, MCP, S3 and the Iceberg catalog from the
//! API crates and keeps their modules at the paths the node and its tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

pub use aruna_api_core::{
    auth, cors, csp, error, forwarded, https, jobs, metadata, monitoring, rate_limit, telemetry,
};
use aruna_api_core::{features, object_key};
pub use aruna_api_mcp::mcp;
pub use aruna_api_s3::s3;

pub mod openapi;
pub mod portal;
pub mod routes;
pub mod server;

#[cfg(test)]
mod https_tests;
#[cfg(any(test, feature = "test-hooks"))]
pub mod tests;
