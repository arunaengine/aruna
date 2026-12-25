//! Crate root for the storage routes: buckets, objects, tables, placement, staging, sync, DRS
//! and identifier rules.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![expect(
    clippy::result_large_err,
    reason = "route errors keep their detail inline; boxing it would allocate on every error"
)]

// The shared modules keep the paths these routes had inside the former single API crate.
use aruna_api_core::{
    auth, download, error, features, forwarded, job_service, jobs, lookup, metadata, object_key,
    rate_limit, server, storage_errors,
};

pub mod routes;

#[cfg(test)]
pub mod tests;
