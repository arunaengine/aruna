//! Defines the storage persist policy, the default block cache size of the node database and when
//! one of its calls counts as slow.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

/// Block cache of the node database with its document sync rows; Fjall's 32 MiB default rereads
/// blocks on large scans and long topic histories.
pub const CACHE_BYTES: u64 = 768 << 20;
/// A database call that takes at least this long is reported as slow by default.
pub const SLOW_CALL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FjallPersistPolicy {
    #[default]
    Buffer,
    SyncAll,
}

impl FjallPersistPolicy {
    pub fn label(self) -> &'static str {
        match self {
            Self::Buffer => "buffer",
            Self::SyncAll => "sync_all",
        }
    }
}

impl std::str::FromStr for FjallPersistPolicy {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "buffer" => Ok(Self::Buffer),
            "sync_all" => Ok(Self::SyncAll),
            other => Err(format!("unsupported fjall persist policy `{other}`")),
        }
    }
}
