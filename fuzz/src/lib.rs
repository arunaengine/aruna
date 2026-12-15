//! Shared fixtures and seed builders of the fuzz targets, one module per fuzzed area.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod kpabe;
#[cfg(feature = "nfs")]
pub mod nfs;
#[cfg(feature = "peer")]
pub mod peer;
#[cfg(feature = "smb")]
pub mod smb;
