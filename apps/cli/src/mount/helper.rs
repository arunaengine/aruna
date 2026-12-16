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

/// Invokes the native OS mount helper for the running loopback SMB tunnel.
pub async fn mount_share(os: TargetOs, spec: &MountSpec) -> Result<Option<ActiveMount>, CliError> {
    match os {
        TargetOs::Macos => mount_macos(spec).await.map(Some),
        TargetOs::Linux => mount_linux(spec).await,
        TargetOs::Windows { .. } => mount_windows(spec).await.map(Some),
    }
}

/// Unmounts an active OS mount created by `mount_share`, propagating failures so callers keep the
/// tunnel and credentials alive while a filesystem is still busy.
pub async fn unmount_share(active: &ActiveMount) -> Result<(), CliError> {
    match active {
        ActiveMount::MacosDir(path) => {
            let output = Command::new("umount").arg(path).output().await?;
            if output.status.success() {
                return Ok(());
            }
            let detail = String::from_utf8_lossy(&output.stderr);
            Err(CliError::Io(std::io::Error::other(format!(
                "umount {} failed ({}): {}",
                path.display(),
                output.status,
                detail.trim()
            ))))
        }
        ActiveMount::LinuxGvfs(uri) => {
            let output = Command::new("gio")
                .args(["mount", "-u", uri])
                .output()
                .await?;
            if output.status.success() {
                return Ok(());
            }
            let detail = String::from_utf8_lossy(&output.stderr);
            Err(CliError::Io(std::io::Error::other(format!(
                "gio mount -u {uri} failed ({}): {}",
                output.status,
                detail.trim()
            ))))
        }
        ActiveMount::WindowsDrive(target) => {
            if target.is_empty() || target == "*" {
                return Err(CliError::usage(
                    "refusing to run unsafe Windows unmount target",
                ));
            }
            unmount_windows(target).await
        }
    }
}

/// Returns active Linux kernel CIFS mountpoints attached to this loopback SMB tunnel `spec`.
pub fn manual_cifs_mounts(spec: &MountSpec) -> Vec<String> {
    #[cfg(target_os = "linux")]
    {
        let mut resolved = spec.clone();
        if let Some(ref mountpoint) = spec.mountpoint
            && let Ok(canonical) = std::fs::canonicalize(mountpoint)
        {
            resolved.mountpoint = Some(canonical);
        }
        std::fs::read_to_string("/proc/mounts")
            .map(|table| parse_cifs_mounts(&table, &resolved))
            .unwrap_or_default()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = spec;
        Vec::new()
    }
}

/// Parses `/proc/mounts` lines for active loopback CIFS mounts matching `spec` (falling back to
/// share and optional mountpoint when Linux omits `port=`).
pub fn parse_cifs_mounts(table: &str, spec: &MountSpec) -> Vec<String> {
    let mut mounts = Vec::new();
    for line in table.lines() {
        let mut fields = line.split_whitespace();
        let (Some(source), Some(target), Some(fstype), Some(opts)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if fstype != "cifs" {
            continue;
        }
        let loopback = source.starts_with("//127.0.0.1/")
            || source.starts_with(r"\\127.0.0.1\")
            || opts.split(',').any(|opt| opt == "addr=127.0.0.1");
        if !loopback {
            continue;
        }
        let decoded_target = unescape_proc(target);
        let explicit_port = opts.split(',').find_map(|opt| {
            opt.strip_prefix("port=")
                .and_then(|v| v.parse::<u16>().ok())
        });
        let matched = match explicit_port {
            Some(port) => port == spec.port,
            None => {
                matches_share(source, &spec.bucket, &spec.prefix)
                    && spec
                        .mountpoint
                        .as_deref()
                        .is_none_or(|expected| Path::new(&decoded_target) == expected)
            }
        };
        if matched {
            mounts.push(decoded_target);
        }
    }
    mounts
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

#[cfg(target_os = "macos")]
async fn mount_macos(spec: &MountSpec) -> Result<ActiveMount, CliError> {
    let dir = spec
        .mountpoint
        .clone()
        .unwrap_or_else(|| default_folder(&spec.bucket));
    tokio::fs::create_dir_all(&dir).await?;
    let share_url = display_url(spec.port, &spec.bucket, &spec.prefix);
    let access_key = spec.access_key.clone();
    let secret_key = spec.secret_key.clone();
    let read_only = spec.read_only;
    let has_prefix = !spec.prefix.is_empty();
    let target_dir = dir.clone();
    tokio::task::spawn_blocking(move || {
        macos_netfs::mount(
            &share_url,
            &target_dir,
            &access_key,
            &secret_key,
            read_only,
            has_prefix,
        )
    })
    .await
    .map_err(|error| CliError::Io(std::io::Error::other(error.to_string())))??;
    Ok(ActiveMount::MacosDir(dir))
}

#[cfg(not(target_os = "macos"))]
async fn mount_macos(_spec: &MountSpec) -> Result<ActiveMount, CliError> {
    Err(CliError::usage(
        "macOS SMB mount is only supported on macOS",
    ))
}

async fn mount_linux(spec: &MountSpec) -> Result<Option<ActiveMount>, CliError> {
    if spec.mountpoint.is_some() {
        // Explicit Linux mount paths require root CAP_SYS_ADMIN (`mount -t cifs`); print a hint.
        return Ok(None);
    }
    let uri = display_url(spec.port, &spec.bucket, &spec.prefix);
    let mut child = match Command::new("gio")
        .args(["mount", &uri])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if let Some(mut stdin) = child.stdin.take() {
        // `gio mount` prompts for User, Domain, Password in that order.
        let payload = format!("{}\nARUNA\n{}\n", spec.access_key, spec.secret_key);
        let _ = stdin.write_all(payload.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        eprintln!(
            "warning: gio mount did not complete ({}); mount manually while the tunnel stays open",
            stderr.trim()
        );
        return Ok(None);
    }
    Ok(Some(ActiveMount::LinuxGvfs(uri)))
}

#[cfg(windows)]
async fn mount_windows(spec: &MountSpec) -> Result<ActiveMount, CliError> {
    if spec.port == 445 {
        let drive = spec
            .mountpoint
            .as_deref()
            .and_then(normalize_drive)
            .or_else(windows_net::pick_drive);
        let unc = windows_unc(&spec.bucket, &spec.prefix);
        let user = spec.access_key.clone();
        let pass = spec.secret_key.clone();
        let target = tokio::task::spawn_blocking(move || {
            windows_net::connect(drive.as_deref(), &unc, &user, &pass)
        })
        .await
        .map_err(|error| CliError::Io(std::io::Error::other(error.to_string())))??;
        return Ok(ActiveMount::WindowsDrive(target));
    }
    let payload = windows_stdin_payload(spec)?;
    let mut child = Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            WINDOWS_MOUNT_SCRIPT,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(payload.as_bytes()).await?;
        stdin.shutdown().await?;
    }
    let output = child.wait_with_output().await?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        return Err(CliError::Io(std::io::Error::other(format!(
            "New-SmbMapping failed: {}",
            stderr.trim()
        ))));
    }
    let target = windows_target(spec, &stdout);
    Ok(ActiveMount::WindowsDrive(target))
}

#[cfg(not(windows))]
async fn mount_windows(_spec: &MountSpec) -> Result<ActiveMount, CliError> {
    Err(CliError::usage(
        "Windows SMB mount is only supported on Windows",
    ))
}

#[cfg(windows)]
async fn unmount_windows(target: &str) -> Result<(), CliError> {
    let name = target.to_string();
    tokio::task::spawn_blocking(move || windows_net::disconnect(&name))
        .await
        .map_err(|error| CliError::Io(std::io::Error::other(error.to_string())))?
}

#[cfg(not(windows))]
async fn unmount_windows(target: &str) -> Result<(), CliError> {
    let output = Command::new("net")
        .args(["use", target, "/delete", "/yes"])
        .output()
        .await?;
    if output.status.success() {
        return Ok(());
    }
    let detail = String::from_utf8_lossy(&output.stderr);
    Err(CliError::Io(std::io::Error::other(format!(
        "net use {target} /delete failed ({}): {}",
        output.status,
        detail.trim()
    ))))
}

/// Decodes the octal escapes Linux uses in `/proc/mounts` fields.
fn unescape_proc(raw: &str) -> String {
    raw.replace(r"\040", " ")
        .replace(r"\011", "\t")
        .replace(r"\012", "\n")
        .replace(r"\134", r"\")
}

/// Checks whether a `/proc/mounts` CIFS source matches the requested loopback share.
fn matches_share(source: &str, bucket: &str, prefix: &str) -> bool {
    let normalized = unescape_proc(source).replace('\\', "/");
    let Some((_, rest)) = normalized
        .strip_prefix("//")
        .and_then(|after| after.split_once('/'))
    else {
        return false;
    };
    let clean_rest = rest.trim_end_matches('/');
    let clean_prefix = prefix.trim_matches('/');
    if clean_prefix.is_empty() {
        clean_rest == bucket
    } else {
        clean_rest == format!("{bucket}/{clean_prefix}")
    }
}

// The macOS NetFS calls are reachable only through FFI, so this module opts in to unsafe code
// and keeps a SAFETY comment on every site.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
#[deny(clippy::undocumented_unsafe_blocks)]
mod macos_netfs {
    use std::ffi::c_void;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    use crate::error::CliError;

    type CfAlloc = *const c_void;
    type CfRef = *const c_void;
    type CfStr = *const c_void;
    type CfUrl = *const c_void;
    type CfArray = *const c_void;
    type CfNum = *const c_void;
    type CfMutDict = *mut c_void;
    type CfIndex = isize;

    const UTF8_ENC: u32 = 0x0800_0100;
    const SINT32_KIND: CfIndex = 3;
    const MNT_RDONLY: i32 = 0x0000_0001;

    // SAFETY: the functions match their C prototypes; the two callback statics are `u8` stand-ins
    // for exported structures, and only their addresses reach CoreFoundation.
    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        #[link_name = "kCFAllocatorDefault"]
        static CF_ALLOC: CfAlloc;
        #[link_name = "kCFBooleanTrue"]
        static CF_TRUE: CfRef;
        #[link_name = "kCFTypeDictionaryKeyCallBacks"]
        static CF_KEY_CBS: u8;
        #[link_name = "kCFTypeDictionaryValueCallBacks"]
        static CF_VAL_CBS: u8;
        #[link_name = "CFRelease"]
        fn cf_release(cf: CfRef);
        #[link_name = "CFStringCreateWithBytes"]
        fn cf_str_bytes(
            alloc: CfAlloc,
            bytes: *const u8,
            num_bytes: CfIndex,
            encoding: u32,
            is_external: u8,
        ) -> CfStr;
        #[link_name = "CFURLCreateWithString"]
        fn cf_url_str(alloc: CfAlloc, url_string: CfStr, base_url: CfUrl) -> CfUrl;
        #[link_name = "CFURLCreateFromFileSystemRepresentation"]
        fn cf_url_path(
            alloc: CfAlloc,
            buffer: *const u8,
            buf_len: CfIndex,
            is_directory: u8,
        ) -> CfUrl;
        #[link_name = "CFDictionaryCreateMutable"]
        fn cf_dict_new(
            alloc: CfAlloc,
            capacity: CfIndex,
            key_callbacks: *const c_void,
            value_callbacks: *const c_void,
        ) -> CfMutDict;
        #[link_name = "CFDictionarySetValue"]
        fn cf_dict_set(dict: CfMutDict, key: CfRef, value: CfRef);
        #[link_name = "CFNumberCreate"]
        fn cf_num_new(alloc: CfAlloc, kind: CfIndex, value_ptr: *const c_void) -> CfNum;
    }

    // SAFETY: the declaration matches the C prototype of NetFSMountURLSync in NetFS.h.
    #[link(name = "NetFS", kind = "framework")]
    unsafe extern "C" {
        #[link_name = "NetFSMountURLSync"]
        fn netfs_mount(
            url: CfUrl,
            mountpath: CfUrl,
            user: CfStr,
            passwd: CfStr,
            open_options: CfMutDict,
            mount_options: CfMutDict,
            mountpoints: *mut CfArray,
        ) -> i32;
    }

    struct CfOwned(CfRef);

    impl Drop for CfOwned {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `CfOwned` holds one owned, non-null reference, and drop runs once.
                unsafe { cf_release(self.0) };
            }
        }
    }

    fn cf_string(text: &str) -> Result<CfOwned, CliError> {
        // SAFETY: CF copies the bytes of `text`, which outlive the call; the length is in bytes.
        let raw =
            unsafe { cf_str_bytes(CF_ALLOC, text.as_ptr(), text.len() as CfIndex, UTF8_ENC, 0) };
        if raw.is_null() {
            return Err(CliError::Io(std::io::Error::other(
                "CoreFoundation failed to allocate string",
            )));
        }
        Ok(CfOwned(raw))
    }

    fn cf_dict() -> Result<CfOwned, CliError> {
        // SAFETY: the callback structs are the framework's own statics, passed only by address.
        let raw = unsafe {
            cf_dict_new(
                CF_ALLOC,
                0,
                (&raw const CF_KEY_CBS).cast(),
                (&raw const CF_VAL_CBS).cast(),
            )
        };
        if raw.is_null() {
            return Err(CliError::Io(std::io::Error::other(
                "CoreFoundation failed to allocate dictionary",
            )));
        }
        Ok(CfOwned(raw.cast()))
    }

    pub(super) fn mount(
        share_url: &str,
        dir: &Path,
        user: &str,
        password: &str,
        read_only: bool,
        has_prefix: bool,
    ) -> Result<(), CliError> {
        let url_str = cf_string(share_url)?;
        // SAFETY: `url_str` is a live CFString owned here, and a null base URL is allowed.
        let url = unsafe { cf_url_str(CF_ALLOC, url_str.0, std::ptr::null()) };
        if url.is_null() {
            return Err(CliError::usage(format!("invalid SMB URL: {share_url}")));
        }
        let url = CfOwned(url);

        let bytes = dir.as_os_str().as_bytes();
        // SAFETY: `bytes` borrows the path and outlives the call, and the length is in bytes.
        let path_url = unsafe { cf_url_path(CF_ALLOC, bytes.as_ptr(), bytes.len() as CfIndex, 1) };
        if path_url.is_null() {
            return Err(CliError::Io(std::io::Error::other(format!(
                "invalid mount directory path: {}",
                dir.display()
            ))));
        }
        let path_url = CfOwned(path_url);

        let user_cf = cf_string(user)?;
        let pass_cf = cf_string(password)?;

        let open_opts = cf_dict()?;
        let ui_key = cf_string("UIOption")?;
        let no_ui = cf_string("NoUI")?;
        // SAFETY: all three are live CF objects, and the dictionary retains the key and value.
        unsafe { cf_dict_set(open_opts.0.cast_mut(), ui_key.0, no_ui.0) };

        let mount_opts = cf_dict()?;
        let at_dir_key = cf_string("MountAtMountDir")?;
        // SAFETY: all three are live CF objects, and the dictionary retains the key and value.
        unsafe { cf_dict_set(mount_opts.0.cast_mut(), at_dir_key.0, CF_TRUE) };
        let sub_key = cf_string("AllowSubMounts")?;
        if has_prefix {
            // SAFETY: all three are live CF objects, and the dictionary retains the key and value.
            unsafe { cf_dict_set(mount_opts.0.cast_mut(), sub_key.0, CF_TRUE) };
        }
        let _flags_key;
        let _flags_val;
        if read_only {
            _flags_key = cf_string("MountFlags")?;
            let flags = MNT_RDONLY;
            // SAFETY: `flags` is a live i32, which matches the kCFNumberSInt32Type kind passed.
            let num = unsafe { cf_num_new(CF_ALLOC, SINT32_KIND, (&raw const flags).cast()) };
            if num.is_null() {
                return Err(CliError::Io(std::io::Error::other(
                    "CoreFoundation failed to allocate mount flags",
                )));
            }
            _flags_val = CfOwned(num);
            // SAFETY: all three are live CF objects, and the dictionary retains the key and value.
            unsafe {
                cf_dict_set(mount_opts.0.cast_mut(), _flags_key.0, _flags_val.0);
            }
        }

        let mut mountpoints: CfArray = std::ptr::null();
        // SAFETY: all arguments are live CF objects owned here; `mountpoints` is a writable slot.
        let status = unsafe {
            netfs_mount(
                url.0,
                path_url.0,
                user_cf.0,
                pass_cf.0,
                open_opts.0.cast_mut(),
                mount_opts.0.cast_mut(),
                &mut mountpoints,
            )
        };
        if !mountpoints.is_null() {
            // SAFETY: assumes NetFS hands any non-null `mountpoints` to the caller, also when the
            // mount fails; it is released once here.
            unsafe { cf_release(mountpoints) };
        }
        if status != 0 {
            let err = std::io::Error::from_raw_os_error(status);
            return Err(CliError::Io(std::io::Error::other(format!(
                "NetFSMountURLSync failed (code {status}): {err}"
            ))));
        }
        Ok(())
    }
}

// The Windows WNet calls are reachable only through FFI, so this module opts in to unsafe code
// and keeps a SAFETY comment on every site.
#[cfg(windows)]
#[allow(unsafe_code)]
#[deny(clippy::undocumented_unsafe_blocks)]
mod windows_net {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::path::Path;

    use windows::Win32::Foundation::{ERROR_NOT_CONNECTED, NO_ERROR};
    use windows::Win32::NetworkManagement::WNet::{
        CONNECT_TEMPORARY, NET_CONNECT_FLAGS, NETRESOURCEW, RESOURCETYPE_DISK, WNetAddConnection2W,
        WNetCancelConnection2W,
    };
    use windows::core::{PCWSTR, PWSTR};

    use crate::error::CliError;

    fn to_wide(value: &str) -> Vec<u16> {
        OsStr::new(value)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect()
    }

    pub(super) fn pick_drive() -> Option<String> {
        for letter in (b'D'..=b'Z').rev() {
            let root = format!("{}:\\", letter as char);
            if !Path::new(&root).exists() {
                return Some(format!("{}:", letter as char));
            }
        }
        None
    }

    pub(super) fn connect(
        drive: Option<&str>,
        unc: &str,
        user: &str,
        password: &str,
    ) -> Result<String, CliError> {
        let mut local_wide = drive.map(to_wide);
        let mut remote_wide = to_wide(unc);
        let user_wide = to_wide(user);
        let pass_wide = to_wide(password);
        let resource = NETRESOURCEW {
            dwType: RESOURCETYPE_DISK,
            lpLocalName: local_wide
                .as_mut()
                .map_or(PWSTR::null(), |buf| PWSTR(buf.as_mut_ptr())),
            lpRemoteName: PWSTR(remote_wide.as_mut_ptr()),
            ..NETRESOURCEW::default()
        };
        // SAFETY: `resource` and the NUL-terminated wide strings it points to outlive the call.
        let code = unsafe {
            WNetAddConnection2W(
                &resource,
                PCWSTR(pass_wide.as_ptr()),
                PCWSTR(user_wide.as_ptr()),
                CONNECT_TEMPORARY,
            )
        };
        if code != NO_ERROR {
            return Err(CliError::Io(std::io::Error::other(format!(
                "WNetAddConnection2W failed with Win32 error {}",
                code.0
            ))));
        }
        Ok(drive.map(str::to_string).unwrap_or_else(|| unc.to_string()))
    }

    pub(super) fn disconnect(target: &str) -> Result<(), CliError> {
        let wide = to_wide(target);
        // SAFETY: `wide` is a NUL-terminated UTF-16 name that outlives the call.
        let code =
            unsafe { WNetCancelConnection2W(PCWSTR(wide.as_ptr()), NET_CONNECT_FLAGS(0), false) };
        if code == NO_ERROR || code == ERROR_NOT_CONNECTED {
            return Ok(());
        }
        Err(CliError::Io(std::io::Error::other(format!(
            "WNetCancelConnection2W failed for {target} with Win32 error {}",
            code.0
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_spec() -> MountSpec {
        MountSpec {
            port: 14450,
            bucket: "my-bucket".to_string(),
            prefix: "raw/run 1".to_string(),
            access_key: "AKIA+1".to_string(),
            secret_key: "sec/ret@1".to_string(),
            mountpoint: None,
            read_only: false,
        }
    }

    #[test]
    fn recognizes_drives() {
        assert_eq!(normalize_drive(Path::new("z:")).as_deref(), Some("Z:"));
        assert_eq!(normalize_drive(Path::new(r"D:\")).as_deref(), Some("D:"));
        assert!(!is_drive_letter(Path::new(r"C:\Users\me\Aruna")));
        assert!(!is_drive_letter(Path::new("/mnt/aruna")));
    }

    #[test]
    fn encodes_smb_urls() {
        let spec = sample_spec();
        assert_eq!(
            display_url(spec.port, &spec.bucket, &spec.prefix),
            "smb://127.0.0.1:14450/my%2Dbucket/raw/run%201"
        );
        assert!(!manual_hint(TargetOs::Macos, &spec, None).contains("sec/ret@1"));
        assert!(!manual_hint(TargetOs::Linux, &spec, None).contains("sec/ret@1"));
        assert!(
            !manual_hint(TargetOs::Windows { build: 26100 }, &spec, None).contains("sec/ret@1")
        );
    }

    #[test]
    fn hints_include_prefix() {
        let mut spec = sample_spec();
        spec.read_only = true;
        spec.mountpoint = Some(PathBuf::from("/mnt/aruna data"));
        let cred = Path::new("/run/user/1000/aruna-smb-test.cred");
        let linux = manual_hint(TargetOs::Linux, &spec, Some(cred));
        assert!(!linux.contains("gio mount"));
        assert!(linux.contains("'//127.0.0.1/my-bucket/raw/run 1'"));
        assert!(linux.contains("'/mnt/aruna data'"));
        assert!(linux.contains("credentials=/run/user/1000/aruna-smb-test.cred,ro"));
        assert!(!linux.contains("sec/ret@1"));

        let mac = manual_hint(TargetOs::Macos, &spec, None);
        assert!(mac.contains("mount_smbfs -o rdonly "));
        assert!(mac.contains("/my%2Dbucket/raw/run%201'"));
        assert!(mac.contains("'/mnt/aruna data'"));
        assert!(!mac.contains("<SECRET>"));
    }

    #[test]
    fn writes_private_credentials() {
        let guard = write_credentials_file("AKIA+1", "sec/ret@1").expect("writes file");
        let path = guard.path().to_path_buf();
        let body = std::fs::read_to_string(&path).expect("reads file");
        assert_eq!(body, "username=AKIA+1\npassword=sec/ret@1\ndomain=ARUNA\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        drop(guard);
        assert!(!path.exists(), "credentials file removed on drop");
        assert!(write_credentials_file("bad\nuser", "secret").is_err());
    }

    #[test]
    fn formats_windows_stdin() {
        let mut spec = sample_spec();
        spec.prefix.clear();
        spec.mountpoint = Some(PathBuf::from("z:"));
        assert_eq!(
            windows_stdin_payload(&spec).unwrap(),
            "Z:\n\\\\127.0.0.1\\my-bucket\nAKIA+1\nsec/ret@1\n14450\n"
        );
        spec.secret_key = "bad\npass".to_string();
        assert!(windows_stdin_payload(&spec).is_err());
    }

    #[test]
    fn extracts_assigned_drive() {
        assert_eq!(
            parse_drive("Drive Y: is now connected to \\\\127.0.0.1\\data.\n"),
            Some("Y:".to_string())
        );
        assert_eq!(parse_drive("The command completed successfully."), None);
    }

    #[test]
    fn resolves_windows_target() {
        let mut spec = sample_spec();
        assert_eq!(windows_target(&spec, "Drive Y: is now connected."), "Y:");
        assert_eq!(
            windows_target(&spec, "The command completed successfully."),
            r"\\127.0.0.1\my-bucket\raw\run 1"
        );
        spec.mountpoint = Some(PathBuf::from("z:"));
        assert_eq!(windows_target(&spec, ""), "Z:");
        let unc = ActiveMount::WindowsDrive(r"\\127.0.0.1\my-bucket".to_string());
        assert_eq!(unc.display_target(), r"\\127.0.0.1\my-bucket");
    }

    #[test]
    fn quotes_windows_spaces() {
        let spec = sample_spec();
        let hint = manual_hint(TargetOs::Windows { build: 26100 }, &spec, None);
        assert!(hint.contains(r#""\\127.0.0.1\my-bucket\raw\run 1""#));
        assert!(hint.contains(" * /USER:AKIA+1"));
    }

    #[tokio::test]
    async fn refuses_unsafe_unmount() {
        let unsafe_mount = ActiveMount::WindowsDrive("*".to_string());
        assert!(unmount_share(&unsafe_mount).await.is_err());
    }

    #[test]
    fn parses_cifs_mounts() {
        let table = concat!(
            "//127.0.0.1/data /mnt/aruna\\040share cifs rw,vers=3.1.1,addr=127.0.0.1,port=14450 0 0\n",
            "//10.0.0.5/other /mnt/other cifs rw,vers=3.1.1,port=14450 0 0\n",
            "//127.0.0.1/data /mnt/other-port cifs rw,vers=3.1.1,port=19999 0 0\n",
            "//127.0.0.1/my-bucket/raw/run\\0401 /mnt/kernel\\040mount cifs rw,relatime,vers=3.1.1,cache=strict,username=AKIA+1,addr=127.0.0.1,file_mode=0755,dir_mode=0755 0 0\n",
            "//127.0.0.1/other-bucket /mnt/kernel\\040mount cifs rw,relatime,vers=3.1.1,addr=127.0.0.1 0 0\n",
        );
        let mut spec = sample_spec();
        spec.mountpoint = Some(PathBuf::from("/mnt/kernel mount"));
        assert_eq!(
            parse_cifs_mounts(table, &spec),
            vec!["/mnt/aruna share", "/mnt/kernel mount"]
        );
        spec.port = 12345;
        assert_eq!(parse_cifs_mounts(table, &spec), vec!["/mnt/kernel mount"]);
        spec.mountpoint = Some(PathBuf::from("/mnt/different"));
        assert!(parse_cifs_mounts(table, &spec).is_empty());
        spec.mountpoint = None;
        assert_eq!(parse_cifs_mounts(table, &spec), vec!["/mnt/kernel mount"]);
    }
}
