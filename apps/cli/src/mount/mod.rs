//! Reusable local mount drivers: HTTPS WebSocket SMB tunnel and Windows Cloud Files sync root.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod cloud;
pub mod helper;
pub mod placeholder;
pub mod s3_store;
pub mod tunnel;
#[cfg(windows)]
pub mod win32;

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
            build: cloud::windows_build(),
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        TargetOs::Linux
    }
}

/// Resolves the requested driver against the host platform and optional mount target.
pub fn select_driver(
    requested: MountDriver,
    os: TargetOs,
    mountpoint: Option<&Path>,
) -> Result<ResolvedDriver, CliError> {
    match requested {
        MountDriver::Smb => Ok(ResolvedDriver::Smb),
        MountDriver::CloudFiles => match os {
            TargetOs::Windows { .. } => Ok(ResolvedDriver::CloudFiles),
            TargetOs::Macos | TargetOs::Linux => Err(CliError::usage(
                "the cloud-files mount driver is only available on Windows; use --driver smb",
            )),
        },
        MountDriver::Auto => match os {
            TargetOs::Macos | TargetOs::Linux => Ok(ResolvedDriver::Smb),
            TargetOs::Windows { build } => {
                let wants_drive = mountpoint.is_some_and(helper::is_drive_letter);
                if wants_drive {
                    if build >= SMB_PORT_BUILD {
                        Ok(ResolvedDriver::Smb)
                    } else {
                        Err(CliError::usage(
                            "Windows 10 and Windows 11 builds older than 24H2 cannot mount custom SMB ports to a drive letter; omit the drive letter or pass a local folder path to use Windows Cloud Files, or pass --driver smb --port 445",
                        ))
                    }
                } else if mountpoint.is_some() || build < SMB_PORT_BUILD {
                    Ok(ResolvedDriver::CloudFiles)
                } else {
                    Ok(ResolvedDriver::Smb)
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_smb_unix() {
        assert_eq!(
            select_driver(MountDriver::Auto, TargetOs::Macos, None).unwrap(),
            ResolvedDriver::Smb
        );
        assert_eq!(
            select_driver(
                MountDriver::Auto,
                TargetOs::Linux,
                Some(Path::new("/mnt/a"))
            )
            .unwrap(),
            ResolvedDriver::Smb
        );
        assert!(select_driver(MountDriver::CloudFiles, TargetOs::Linux, None).is_err());
        assert!(select_driver(MountDriver::CloudFiles, TargetOs::Macos, None).is_err());
    }

    #[test]
    fn picks_windows_driver() {
        let win10 = TargetOs::Windows { build: 19045 };
        let win11_old = TargetOs::Windows { build: 22631 };
        let win11_24h2 = TargetOs::Windows { build: 26100 };

        assert_eq!(
            select_driver(MountDriver::Auto, win10, None).unwrap(),
            ResolvedDriver::CloudFiles
        );
        assert_eq!(
            select_driver(MountDriver::Auto, win11_old, None).unwrap(),
            ResolvedDriver::CloudFiles
        );
        assert_eq!(
            select_driver(
                MountDriver::Auto,
                win10,
                Some(Path::new(r"C:\Users\me\Aruna\data"))
            )
            .unwrap(),
            ResolvedDriver::CloudFiles
        );
        assert!(select_driver(MountDriver::Auto, win10, Some(Path::new("Z:"))).is_err());
        assert_eq!(
            select_driver(MountDriver::Smb, win10, Some(Path::new("Z:"))).unwrap(),
            ResolvedDriver::Smb
        );
        assert_eq!(
            select_driver(MountDriver::Auto, win11_24h2, None).unwrap(),
            ResolvedDriver::Smb
        );
        assert_eq!(
            select_driver(MountDriver::Auto, win11_24h2, Some(Path::new("Z:"))).unwrap(),
            ResolvedDriver::Smb
        );
        assert_eq!(
            select_driver(
                MountDriver::Auto,
                win11_24h2,
                Some(Path::new(r"C:\Users\me\Aruna\data"))
            )
            .unwrap(),
            ResolvedDriver::CloudFiles
        );
    }
}
