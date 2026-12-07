//! The shared API fixtures of the facade tests; the metadata fixtures are public under `test-hooks`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[cfg(feature = "test-hooks")]
pub use aruna_api_metadata::tests::metadata_fixtures;

#[cfg(test)]
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;

#[cfg(test)]
#[path = "../../api-core/src/tests/users.rs"]
pub mod users;
