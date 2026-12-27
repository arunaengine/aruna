//! Lets the nodes of a migrated realm decide by themselves over rights, users and settings when
//! they meet for the first time. It goes once nobody comes from release 3.0.0-alpha.232 any more.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod decide;
pub mod join;
pub mod meet;
pub mod part;
pub mod registers;

/// Why the realm cannot decide.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecisionError(pub String);

/// A refusal in plain words.
pub(crate) fn refused(message: String) -> DecisionError {
    DecisionError(message)
}
