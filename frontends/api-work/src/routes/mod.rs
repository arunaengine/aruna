//! The work and integration route families, merged into the REST router by the API facade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod applets;
pub mod assistant;
pub mod execution;
pub mod hooks;
pub mod install_changes;
pub mod notifications;
pub mod plugin_installs;
pub mod plugin_runs;
pub mod plugins;
pub mod provenance;
pub mod running_jobs;
pub mod shares;

pub(crate) mod notification_calls;

pub(crate) use aruna_api_access::routes::{access, info};
pub(crate) use aruna_api_core::routes::{inventory, management_relay, relay, routes_at};
pub(crate) use aruna_api_metadata::routes::{federation, git, metadata, rocrate_import};
pub(crate) use aruna_api_storage::routes::{iceberg, staging, storage};
