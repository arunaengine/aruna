//! Crate root for the work and integration routes: jobs, workflows, TES, automations, applets,
//! the assistant, plugins, notifications, shares and provenance exports.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts and job examples.
#![recursion_limit = "512"]
#![expect(
    clippy::result_large_err,
    reason = "route errors keep their detail inline; boxing it would allocate on every error"
)]

// The shared modules keep the paths these routes had inside the former single API crate.
use aruna_api_core::{
    auth, download, egress, error, features, forwarded, job_service, jobs, lookup, metadata,
    object_key, openapi, rate_limit, server,
};
use aruna_api_s3::s3;

pub mod routes;

#[cfg(test)]
pub mod tests;
