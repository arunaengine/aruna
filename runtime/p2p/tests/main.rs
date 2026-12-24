//! Builds the net integration test files into one test binary.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proof that a net handle may cross threads exceeds the default limit.
#![recursion_limit = "256"]

mod integration;
mod kind_matrix;
