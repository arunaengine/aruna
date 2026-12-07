//! The shared API fixtures the identity and realm route tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[path = "../../api-core/src/tests/assistant.rs"]
pub mod assistant;
#[path = "../../api-core/src/tests/distributed.rs"]
pub mod distributed;
#[path = "../../api-core/src/tests/realms.rs"]
pub mod realms;
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;
#[path = "../../api-core/src/tests/users.rs"]
pub mod users;
