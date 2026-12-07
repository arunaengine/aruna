//! The shared API fixtures the storage route tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use aruna_api_core::tests::metadata_fixtures;

#[path = "../../api-core/src/tests/assistant.rs"]
pub mod assistant;
#[path = "../../api-core/src/tests/distributed.rs"]
pub mod distributed;
#[path = "../../api-core/src/tests/metadata_state.rs"]
pub mod metadata_state;
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;
#[path = "../../api-core/src/tests/storage_routing.rs"]
pub mod storage_routing;
