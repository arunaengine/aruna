//! The metadata route families, merged into the REST router by the API facade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod federation;
pub mod git;
pub mod link_routes;
pub mod metadata;
pub mod oai;
pub mod pid;
pub mod repository;
pub mod rocrate_import;
pub mod search;

pub(crate) use aruna_api_core::routes::{relay, routes_at};
pub(crate) use aruna_api_storage::routes::storage;
