//! The shared API fixtures the S3 tests use.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[path = "members_tests.rs"]
pub mod members;
#[path = "../../api-core/src/tests/routes.rs"]
pub mod routes;

use proptest::test_runner::{Config, RngSeed};

/// A proptest configuration with a fixed seed that writes no regression files.
pub fn seeded(cases: u32) -> Config {
    Config {
        rng_seed: RngSeed::Fixed(0x5eed_0053),
        failure_persistence: None,
        ..Config::with_cases(cases)
    }
}
