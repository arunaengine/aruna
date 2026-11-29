//! Reusable local mount drivers: HTTPS WebSocket SMB tunnel and Windows Cloud Files sync root.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0


pub mod placeholder;
pub mod s3_store;
pub mod tunnel;

use std::path::Path;

use crate::args::MountDriver;
use crate::error::CliError;

/// First Windows 11 build (24H2) that supports custom SMB TCP ports via `net use /TCPPORT:`.
pub const SMB_PORT_BUILD: u32 = 26100;

/// Host operating system classification used to pick mount drivers and helper commands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetOs {
    Macos,
    Linux,
    Windows { build: u32 },
}

/// Concrete driver selected after resolving `MountDriver::Auto`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedDriver {
    Smb,
    CloudFiles,
}

impl ResolvedDriver {
    pub fn label(self) -> &'static str {
        match self {
            Self::Smb => "smb",
            Self::CloudFiles => "cloud-files",
        }
    }
}

/// Detects the current host platform, including the real Windows build number on Windows.
pub fn current_os() -> TargetOs {
    #[cfg(target_os = "macos")]
    {
        TargetOs::Macos
    }
    #[cfg(target_os = "windows")]
    {
        TargetOs::Windows {
            build: 0,
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        TargetOs::Linux
    }
}

