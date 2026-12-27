//! Runs operations: the drive loop, the effect adapters that carry effects to the backends, the
//! run recorder and the runtime of the jobs on this node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Deep effect adapter dispatch chains exceed the default recursion limit on fresh builds.
#![recursion_limit = "512"]
#![expect(
    clippy::large_enum_variant,
    reason = "enums keep their payload inline; boxing it would allocate for each value"
)]

pub mod clock;
pub mod driver;
pub mod effect_adapters;
#[cfg(any(test, feature = "test-hooks"))]
pub mod explore;
pub mod jobs;
#[cfg(any(test, feature = "test-hooks"))]
pub mod mixed;
pub mod position;
pub mod recorder;
#[cfg(any(test, feature = "test-hooks"))]
pub mod testing;
