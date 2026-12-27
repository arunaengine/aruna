//! Drives operations through the runner for the tests of the node, the API and the doctor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proof that a node context may cross threads exceeds the default limit.
#![recursion_limit = "256"]

pub mod documents;
pub mod export;
pub mod groups;
#[cfg(feature = "work")]
pub mod jobs;
pub mod logs;
pub mod metadata;
#[cfg(feature = "work")]
pub mod plugins;
pub mod projection;
pub mod s3;
pub mod staging;
pub mod tokens;
