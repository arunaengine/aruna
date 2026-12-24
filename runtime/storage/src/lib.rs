//! Declares the storage crate: the storage module, its errors, key indexes, compaction and
//! snapshots.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proofs that a transaction of the database may cross threads exceed the default limit.
#![recursion_limit = "256"]

mod compaction;
pub mod errors;
pub mod key_index;
pub mod limits;
pub mod scan;
pub mod snapshot;
pub mod storage;
pub mod task_timers;
