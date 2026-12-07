//! Crate root for the metadata routes: documents, RO-Crates, Git, PIDs, OAI-PMH, search,
//! repositories, imports and realm federation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

// The shared modules keep the paths these routes had inside the former single API crate.
use aruna_api_core::{
    auth, cors, error, forwarded, job_service, jobs, lookup, metadata, metadata_errors, server,
};

pub mod routes;

#[cfg(any(test, feature = "test-hooks"))]
pub mod tests;
