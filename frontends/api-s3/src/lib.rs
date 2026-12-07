//! Crate root for the S3 protocol frontend: authentication, the bucket and object service and
//! its listener.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

// The shared modules keep the paths the S3 service had inside the former single API crate.
use aruna_api_core::{
    cors, error, forwarded, https, job_service, object_key, rate_limit, telemetry,
};

#[cfg(test)]
use aruna_api_core::{auth, server};

pub mod s3;

/// The storage routes the S3 service shares operations with.
mod routes {
    pub(crate) use aruna_api_storage::routes::storage;
}

#[cfg(test)]
pub mod tests;
