//! The storage route families, merged into the REST router by the API facade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod drs;
pub mod iceberg;
pub mod identifiers;
pub mod placement;
pub mod staging;
pub mod storage;
pub mod sync;

pub(crate) use aruna_api_core::routes::{inventory, management_relay, relay, routes_at};
