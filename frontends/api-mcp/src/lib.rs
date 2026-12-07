//! Crate root for the MCP server: its tools, prompts and resources over the REST operations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

// The shared modules keep the paths the tools had inside the former single API crate.
use aruna_api_core::{
    auth, cors, error, features, job_service, jobs, lookup, metadata, object_key, rate_limit,
    server, telemetry,
};

#[cfg(test)]
use aruna_api_s3::s3;

pub mod mcp;

/// The route modules the tools call into.
mod routes {
    pub(crate) use aruna_api_access::routes::{access, info, secrets};
    pub(crate) use aruna_api_core::routes::relay;
    pub(crate) use aruna_api_metadata::routes::{metadata, search};
    pub(crate) use aruna_api_storage::routes::{iceberg, staging, storage};
    pub(crate) use aruna_api_work::routes::{applets, execution, plugin_installs, plugins};
}

#[cfg(test)]
pub mod tests;
