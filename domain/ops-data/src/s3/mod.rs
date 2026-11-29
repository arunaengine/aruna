//! Groups the S3 surface: buckets, objects, multipart uploads, access keys, policies and the
//! backend import rules that fill buckets from group storage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod abe_copies;
pub mod access;
pub mod bucket;
pub mod fence_store;
pub mod holder_seal;
pub mod imports;
pub mod listing;
pub mod multipart;
pub mod object;
pub mod policy;
pub mod purge_fence;
pub mod realm_usage;
mod rebuild_counts;
pub mod restart_notice;
mod row_fence;
pub mod row_reads;
pub mod session;
pub mod summary_refresh;
pub mod unlock_limit;
pub mod usage;
pub mod usage_rebuild;
mod write_cleanup;

use aruna_core::calls::IoCall;
use aruna_core::effects::Effect;
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::VFS_WATCH_KEYSPACE;
use aruna_core::structs::storage::vfs::VfsWatchKey;
use aruna_core::types::Key;
use aruna_core::vfs_effects::VfsEffect;

/// The watch key row for `(bucket, key)` in `VFS_WATCH_KEYSPACE`.
pub(crate) fn watch_entry(bucket: &str, key: &str) -> Result<(String, Key), ConversionError> {
    let bytes = VfsWatchKey::new(bucket, key)
        .to_bytes()
        .map_err(|error| ConversionError::InvalidLength(error.to_string()))?;
    Ok((VFS_WATCH_KEYSPACE.to_string(), Key::from(bytes)))
}

/// Notifies the file server adapter that heads under `bucket` changed.
pub(crate) fn observe_heads(bucket: &str, keys: Vec<String>) -> Option<IoCall> {
    if keys.is_empty() {
        return None;
    }
    Some(
        Effect::Vfs(Box::new(VfsEffect::ObserveHeads {
            bucket: bucket.to_string(),
            keys,
        }))
        .into(),
    )
}
