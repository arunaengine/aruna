//! Owns the job records module and re-exports its family, identity, input and local parts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod family;
pub mod identity;
pub mod input;
pub mod key_wait;
pub mod launch;
pub mod local;
pub mod membership;
pub mod pages;
pub mod prune;
pub mod record_keys;
pub mod record_rows;
pub mod rows;

#[cfg(test)]
mod tests;
