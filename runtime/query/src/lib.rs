//! SQL and Apache Iceberg tables for Aruna's query workers, outside the node process.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod catalog;
pub mod command;
mod confine;
pub mod data_file;
mod encode;
mod execute;
pub mod finish;
pub mod frames;
mod import;
pub mod job;
pub mod mapped;
mod pinned;
pub mod plan;
pub mod storage;
pub mod supervisor;
pub mod wire;
pub mod worker;
mod xlsx;
