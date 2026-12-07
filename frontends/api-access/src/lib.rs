//! Crate root for the identity and realm routes: users, groups, credentials, sessions, realm
//! information, onboarding, secrets, policies, notifications settings and devices.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Fresh builds overflow the default query depth in nested async layouts.
#![recursion_limit = "512"]
#![allow(clippy::result_large_err)]

// The shared modules keep the paths these routes had inside the former single API crate.
use aruna_api_core::{access_errors, auth, error, features, lookup, metadata, openapi, server};

pub mod routes;

#[cfg(test)]
pub mod tests;
