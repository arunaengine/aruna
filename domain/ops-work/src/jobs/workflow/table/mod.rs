//! Finishes a table job inside its run's workflow: copies the files it wrote into the table,
//! writes the catalog files and moves the table pointer under the job's receipt.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod copy;
pub mod finish;
pub mod store;
