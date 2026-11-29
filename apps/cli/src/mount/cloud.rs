//! Windows Cloud Files API (`cldapi`) sync root provider backed by Aruna S3.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::PathBuf;

use tokio_util::sync::CancellationToken;

use crate::error::CliError;
use crate::mount::s3_store::S3Source;

/// Configuration for running one Windows Cloud Files sync root.
pub struct CloudMountConfig {
    /// Bucket mounted into `sync_root`.
    pub bucket: String,
    /// Optional key prefix inside `bucket` (empty or trailing `/`).
    pub prefix: String,
    /// Canonical remote bucket identity binding this root to its exact node or distributed set.
    pub remote_id: String,
    /// Local NTFS folder registered as the Windows Cloud Files sync root.
    pub sync_root: PathBuf,
    /// Directory storing durable pending placeholder rebinds for crash recovery.
    pub state_dir: PathBuf,
    /// When true, denies local deletes/renames and skips uploading local writes.
    pub read_only: bool,
    /// Auto-refreshing or static S3 client for the target node.
    pub source: S3Source,
    /// Display name recorded in the sync root registration.
    pub display_name: String,
}

/// Real Windows OS build number (`0` on non-Windows platforms).
pub fn windows_build() -> u32 {
    #[cfg(windows)]
    {
        crate::mount::win32::windows_build()
    }
    #[cfg(not(windows))]
    {
        0
    }
}

/// Registers, connects, and serves a Windows Cloud Files sync root until `shutdown` fires.
pub async fn run_cloud_mount(
    config: CloudMountConfig,
    shutdown: CancellationToken,
) -> Result<(), CliError> {
    #[cfg(windows)]
    {
        crate::mount::win32::run_sync_root(config, shutdown).await
    }
    #[cfg(not(windows))]
    {
        let _ = shutdown;
        config.source.close().await;
        Err(CliError::usage(
            "Windows Cloud Files is only available on Windows; use --driver smb on macOS and Linux",
        ))
    }
}
