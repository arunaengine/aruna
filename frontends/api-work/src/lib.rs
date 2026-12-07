//! Crate root for the work and integration routes: jobs, workflows, TES, automations, applets,
//! the assistant, plugins, notifications, shares and provenance exports.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The `json!` examples of the job routes exceed the default macro recursion depth.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

// The shared modules keep the paths these routes had inside the former single API crate.
use aruna_api_core::{
    auth, download, egress, error, features, forwarded, job_service, jobs, lookup, metadata,
    object_key, openapi, rate_limit, server,
};
use aruna_api_s3::s3;

pub mod routes;

#[cfg(test)]
pub mod tests;
