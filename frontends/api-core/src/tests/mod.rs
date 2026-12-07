//! Groups the shared test fixtures of assistant, distributed buckets, execution, metadata state,
//! realm, routes, storage routing and users; the metadata fixtures are public under `test-hooks`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[cfg(test)]
pub mod assistant;
#[cfg(test)]
pub mod distributed;
#[cfg(test)]
pub mod execution;
pub mod metadata_fixtures;
#[cfg(test)]
pub mod metadata_state;
#[cfg(test)]
pub mod realms;
#[cfg(test)]
pub mod routes;
#[cfg(test)]
pub mod storage_routing;
#[cfg(test)]
pub mod users;
