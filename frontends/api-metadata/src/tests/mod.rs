//! The shared API fixtures the metadata route tests use; the metadata fixtures are public under
//! `test-hooks`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[cfg(test)]
pub mod datasets;
pub mod metadata_fixtures;

#[cfg(test)]
#[path = "../../../api-core/src/tests/assistant.rs"]
pub mod assistant;
#[cfg(test)]
#[path = "../../../api-core/src/tests/distributed.rs"]
pub mod distributed;
#[cfg(test)]
#[path = "../../../api-core/src/tests/metadata_state.rs"]
pub mod metadata_state;
#[cfg(test)]
#[path = "../../../api-core/src/tests/routes.rs"]
pub mod routes;
