//! OS mount and unmount command helpers for local loopback SMB 3.1.1 tunnels.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tempfile::{Builder, NamedTempFile};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::error::CliError;
use crate::mount::TargetOs;

/// PowerShell script that maps a custom-port Windows 11 24H2+ SMB share by reading all parameters
/// (including username and password) from stdin so no credential ever appears in argv or env.
#[cfg(windows)]
const WINDOWS_MOUNT_SCRIPT: &str = "\
$drive = [Console]::In.ReadLine(); \
$remote = [Console]::In.ReadLine(); \
$user = [Console]::In.ReadLine(); \
$pass = [Console]::In.ReadLine(); \
$port = [uint16][Console]::In.ReadLine(); \
if (-not $drive) { \
  $drive = (90..68 | ForEach-Object { \"$([char]$_):\" } | \
    Where-Object { -not (Test-Path \"$_\\\") } | Select-Object -First 1); \
} \
$params = @{ RemotePath = $remote; UserName = $user; Password = $pass; TcpPort = $port }; \
if ($drive) { $params.LocalPath = $drive }; \
$mapped = New-SmbMapping @params; \
if ($mapped.LocalPath) { Write-Output $mapped.LocalPath }";

/// Parameters for mounting a local loopback SMB tunnel share on the host OS.
#[derive(Clone, Debug)]
pub struct MountSpec {
    pub port: u16,
    pub bucket: String,
    pub prefix: String,
    pub access_key: String,
    pub secret_key: String,
    pub mountpoint: Option<PathBuf>,
    pub read_only: bool,
}

/// Active OS mount tracked so exit cleanup can cleanly unmount it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveMount {
    /// Mounted directory path on macOS (`umount <path>`).
    MacosDir(PathBuf),
    /// Mounted GVFS URI on Linux (`gio mount -u <uri>`).
    LinuxGvfs(String),
    /// Mapped Windows drive letter or UNC share (`WNetCancelConnection2W` / `net use /delete`).
    WindowsDrive(String),
}

impl ActiveMount {
    /// Human-readable location where the bucket is accessible locally.
    pub fn display_target(&self) -> String {
        match self {
            Self::MacosDir(path) => path.display().to_string(),
            Self::LinuxGvfs(uri) => uri.clone(),
            Self::WindowsDrive(target) => {
                if target.starts_with(r"\\") {
                    target.clone()
                } else {
                    format!("{target}\\")
                }
            }
        }
    }
}

/// Whether `path` looks like a Windows drive letter such as `Z:` or `Z:\`.
pub fn is_drive_letter(path: &Path) -> bool {
    normalize_drive(path).is_some()
}

/// Normalizes `Z:` or `z:\` into uppercase `Z:`.
pub fn normalize_drive(path: &Path) -> Option<String> {
    let raw = path.to_str()?.trim();
    let trimmed = raw
        .strip_suffix('\\')
        .or_else(|| raw.strip_suffix('/'))
        .unwrap_or(raw);
    let bytes = trimmed.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Some(format!("{}:", (bytes[0] as char).to_ascii_uppercase()))
    } else {
        None
    }
}

/// Default local mount folder `<home>/Aruna/<bucket>` (or temp dir fallback).
pub fn default_folder(bucket: &str) -> PathBuf {
    let safe = sanitize_name(bucket);
    dirs::home_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("Aruna")
        .join(safe)
}

fn sanitize_name(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0' => '_',
            other => other,
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "bucket".to_string()
    } else {
        cleaned
    }
}

fn encode_component(raw: &str) -> String {
    utf8_percent_encode(raw, NON_ALPHANUMERIC).to_string()
}

fn share_subpath(prefix: &str) -> String {
    prefix
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(encode_component)
        .collect::<Vec<_>>()
        .join("/")
}

/// Public display URL without secrets, safe to print in logs and instructions.
pub fn display_url(port: u16, bucket: &str, prefix: &str) -> String {
    let bucket = encode_component(bucket);
    let sub = share_subpath(prefix);
    if sub.is_empty() {
        format!("smb://127.0.0.1:{port}/{bucket}")
    } else {
        format!("smb://127.0.0.1:{port}/{bucket}/{sub}")
    }
}

/// Windows UNC target `\\127.0.0.1\<bucket>[\<prefix>]`.
pub fn windows_unc(bucket: &str, prefix: &str) -> String {
    let clean = prefix.trim_matches('/').replace('/', "\\");
    if clean.is_empty() {
        format!(r"\\127.0.0.1\{bucket}")
    } else {
        format!(r"\\127.0.0.1\{bucket}\{clean}")
    }
}

/// Formats the stdin payload passed to the custom-port Windows `New-SmbMapping` script, rejecting
/// control characters so line framing cannot be forged.
pub fn windows_stdin_payload(spec: &MountSpec) -> Result<String, CliError> {
    let invalid = |text: &str| text.contains(['\n', '\r', '\0']);
    if invalid(&spec.bucket)
        || invalid(&spec.prefix)
        || invalid(&spec.access_key)
        || invalid(&spec.secret_key)
    {
        return Err(CliError::usage(
            "SMB mount parameters cannot contain newlines or control characters",
        ));
    }
    let drive = spec
        .mountpoint
        .as_deref()
        .and_then(normalize_drive)
        .unwrap_or_default();
    let unc = windows_unc(&spec.bucket, &spec.prefix);
    Ok(format!(
        "{drive}\n{unc}\n{}\n{}\n{}\n",
        spec.access_key, spec.secret_key, spec.port
    ))
}

/// Temporary mode-0600 `mount.cifs` credentials file removed automatically on drop.
pub struct CredentialsFile {
    file: NamedTempFile,
}

impl CredentialsFile {
    /// Path to pass to `mount -t cifs -o credentials=<path>`.
    pub fn path(&self) -> &Path {
        self.file.path()
    }
}

/// Writes a mode-0600 Linux CIFS credentials file so `sudo mount -t cifs` never takes a secret
/// on the command line or in logs. The returned guard unlinks the file when dropped.
pub fn write_credentials_file(
    access_key: &str,
    secret_key: &str,
) -> Result<CredentialsFile, CliError> {
    let invalid = |text: &str| text.contains(['\n', '\r', '\0']);
    if invalid(access_key) || invalid(secret_key) {
        return Err(CliError::usage(
            "SMB credentials cannot contain newlines or control characters",
        ));
    }
    let dir = credentials_dir();
    let mut file = Builder::new()
        .prefix("aruna-smb-")
        .suffix(".cred")
        .tempfile_in(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    let rendered = file.path().to_string_lossy();
    if rendered.contains([',', '\n', '\r', '\0']) {
        return Err(CliError::usage(
            "temporary credentials path contains a character rejected by mount.cifs",
        ));
    }
    writeln!(
        file,
        "username={access_key}\npassword={secret_key}\ndomain=ARUNA"
    )?;
    file.flush()?;
    Ok(CredentialsFile { file })
}

fn credentials_dir() -> PathBuf {
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        let candidate = PathBuf::from(runtime);
        let text = candidate.to_string_lossy();
        if candidate.is_dir() && !text.contains([',', '\n', '\r', '\0']) {
            return candidate;
        }
    }
    std::env::temp_dir()
}

fn shell_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\\''"))
}

fn cifs_share(bucket: &str, prefix: &str) -> String {
    let clean = prefix.trim_matches('/');
    if clean.is_empty() {
        format!("//127.0.0.1/{bucket}")
    } else {
        format!("//127.0.0.1/{bucket}/{clean}")
    }
}

/// Redacted manual mount instructions shown for `--no-mount` or when auto-mount is unavailable.
pub fn manual_hint(os: TargetOs, spec: &MountSpec, credentials: Option<&Path>) -> String {
    let url = display_url(spec.port, &spec.bucket, &spec.prefix);
    match os {
        TargetOs::Macos => {
            let target = spec
                .mountpoint
                .clone()
                .unwrap_or_else(|| default_folder(&spec.bucket));
            let bucket = encode_component(&spec.bucket);
            let sub = share_subpath(&spec.prefix);
            let share = if sub.is_empty() {
                bucket
            } else {
                format!("{bucket}/{sub}")
            };
            let mode = if spec.read_only { " -o rdonly" } else { "" };
            format!(
                "mount_smbfs{mode} '//{user}@127.0.0.1:{port}/{share}' {}",
                shell_quote(&target.display().to_string()),
                user = encode_component(&spec.access_key),
                port = spec.port,
            )
        }
        TargetOs::Linux => {
            let target = spec
                .mountpoint
                .clone()
                .unwrap_or_else(|| default_folder(&spec.bucket));
            let share = cifs_share(&spec.bucket, &spec.prefix);
            let auth = match credentials {
                Some(path) => format!("credentials={}", path.display()),
                None => format!("username={}", spec.access_key),
            };
            let mode = if spec.read_only { ",ro" } else { "" };
            let options = format!("port={},vers=3.1.1,seal,{auth}{mode}", spec.port);
            let cifs = format!(
                "sudo mount -t cifs {} {} -o {}",
                shell_quote(&share),
                shell_quote(&target.display().to_string()),
                shell_quote(&options),
            );
            if spec.mountpoint.is_some() {
                cifs
            } else {
                format!("gio mount {url}\n  or (with root): {cifs}")
            }
        }
        TargetOs::Windows { .. } => {
            let drive = spec
                .mountpoint
                .as_deref()
                .and_then(normalize_drive)
                .unwrap_or_else(|| "*".to_string());
            let unc = windows_unc(&spec.bucket, &spec.prefix);
            let target = if unc.contains(char::is_whitespace) {
                format!("\"{unc}\"")
            } else {
                unc
            };
            let port_flag = match spec.port {
                445 => String::new(),
                port => format!(" /TCPPORT:{port}"),
            };
            format!(
                "net use {drive} {target} * /USER:{user}{port_flag} /PERSISTENT:NO",
                user = spec.access_key,
            )
        }
    }
}

/// Extracts the auto-assigned drive letter from Windows mount output (for example
/// `Drive Z: is now connected` or `Z:`).
pub fn parse_drive(output: &str) -> Option<String> {
    for token in output.split_whitespace() {
        let trimmed = token.trim_matches(|ch: char| ch == '.' || ch == ',' || ch == '\\');
        let bytes = trimmed.as_bytes();
        if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return Some(format!("{}:", (bytes[0] as char).to_ascii_uppercase()));
        }
    }
    None
}

/// Picks the exact target to disconnect on Windows: the assigned drive letter when known, or this
/// mount's UNC path as fallback (never `*`, which would disconnect every mapped network drive).
pub fn windows_target(spec: &MountSpec, stdout: &str) -> String {
    spec.mountpoint
        .as_deref()
        .and_then(normalize_drive)
        .or_else(|| parse_drive(stdout))
        .unwrap_or_else(|| windows_unc(&spec.bucket, &spec.prefix))
}

