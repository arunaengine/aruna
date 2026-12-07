//! The identity and realm route families, merged into the REST router by the API facade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod access;
pub mod audit;
pub mod device;
pub mod email_profile;
pub mod emails;
pub mod features;
pub mod info;
pub mod node_names;
pub mod oidc_providers;
pub mod onboarding;
pub mod policies;
pub mod portal;
pub mod promotion;
pub mod realm_admins;
pub mod secrets;
pub mod webhooks;

pub(crate) use aruna_api_core::routes::inventory;
pub(crate) use aruna_api_storage::routes::storage;

#[cfg(test)]
#[path = "extractor_tests.rs"]
mod extractor_tests;
