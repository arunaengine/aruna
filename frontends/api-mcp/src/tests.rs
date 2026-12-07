//! The shared API fixtures the MCP tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[path = "../../api-core/src/tests/assistant.rs"]
pub mod assistant;
#[path = "../../api-core/src/tests/distributed.rs"]
pub mod distributed;
#[path = "../../api-s3/src/members_tests.rs"]
pub mod members;
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;
#[path = "../../api-access/src/routes/secrets/fixtures.rs"]
pub mod secrets;
#[path = "../../api-core/src/tests/users.rs"]
pub mod users;
