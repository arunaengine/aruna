//! The shared API fixtures the work and integration route tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use aruna_api_core::tests::metadata_fixtures;

#[path = "../../api-core/src/tests/assistant.rs"]
pub mod assistant;
#[path = "../../api-metadata/src/tests/datasets.rs"]
pub mod datasets;
#[path = "../../api-core/src/tests/distributed.rs"]
pub mod distributed;
#[path = "../../api-core/src/tests/execution.rs"]
pub mod execution;
#[path = "../../api-s3/src/members_tests.rs"]
pub mod members;
#[path = "../../api-core/src/tests/metadata_state.rs"]
pub mod metadata_state;
#[path = "../../api-core/src/tests/realms.rs"]
pub mod realms;
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;
#[path = "../../api-core/src/tests/users.rs"]
pub mod users;
