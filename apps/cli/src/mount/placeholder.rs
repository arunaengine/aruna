//! Platform-independent model for Windows Cloud Files placeholders, identities and ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::error::CliError;

/// Version tag prefixing every encoded `FileIdentity` stored in NTFS placeholder metadata.
pub const IDENTITY_MAGIC: &[u8; 4] = b"ACF2";
/// Maximum placeholder identity size accepted by the Windows Cloud Filter driver.
pub const MAX_IDENTITY_BYTES: usize = 4096;
/// Streaming hydration chunk size (1 MiB) fed to `CfExecute(TRANSFER_DATA)`.
pub const HYDRATION_CHUNK: u64 = 1024 * 1024;
/// Seconds between the Windows FILETIME epoch (1601-01-01) and Unix epoch (1970-01-01).
const WINDOWS_EPOCH_OFFSET: i64 = 11_644_473_600;
/// 100-nanosecond FILETIME ticks per second.
const TICKS_PER_SECOND: i64 = 10_000_000;
/// Bytes before the name of a `FILE_NOTIFY_INFORMATION` record: next offset, action, name length.
const NOTIFY_HEADER: usize = 12;
/// Byte offset of the name in a `USN_RECORD_V2`, where its fixed fields end.
const USN_NAME_OFFSET: usize = 60;

/// Metadata identity embedded inside each Cloud Files placeholder on NTFS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileIdentity {
    pub is_dir: bool,
    pub key: String,
    /// Object ETag bound when the placeholder was created or updated, checked on range reads.
    pub etag: Option<String>,
}

impl FileIdentity {
    /// Encodes the identity into the compact binary format stored by `cldapi`.
    pub fn encode(&self) -> Result<Vec<u8>, CliError> {
        validate_key(&self.key)?;
        let etag_bytes = match &self.etag {
            Some(etag) => {
                validate_etag(etag)?;
                etag.as_bytes()
            }
            None if self.is_dir => &[],
            None => {
                return Err(CliError::usage(
                    "Cloud Files file placeholder requires a non-empty ETag",
                ));
            }
        };
        let etag_len = u16::try_from(etag_bytes.len())
            .map_err(|_| CliError::usage("Cloud Files placeholder ETag exceeds u16 length"))?;
        let len = IDENTITY_MAGIC.len() + 1 + 2 + etag_bytes.len() + self.key.len();
        if len > MAX_IDENTITY_BYTES {
            return Err(CliError::usage(format!(
                "object key exceeds Cloud Files identity limit ({MAX_IDENTITY_BYTES} bytes): {}",
                self.key
            )));
        }
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(IDENTITY_MAGIC);
        out.push(u8::from(self.is_dir));
        out.extend_from_slice(&etag_len.to_be_bytes());
        out.extend_from_slice(etag_bytes);
        out.extend_from_slice(self.key.as_bytes());
        Ok(out)
    }

    /// Decodes and validates a binary `FileIdentity` passed back by a Cloud Files callback.
    pub fn decode(raw: &[u8]) -> Result<Self, CliError> {
        let header = IDENTITY_MAGIC.len() + 1 + 2;
        if raw.len() < header || &raw[..4] != IDENTITY_MAGIC {
            return Err(CliError::usage("invalid Cloud Files placeholder identity"));
        }
        let is_dir = match raw[4] {
            0 => false,
            1 => true,
            _ => return Err(CliError::usage("corrupt Cloud Files placeholder kind")),
        };
        let etag_len = u16::from_be_bytes([raw[5], raw[6]]) as usize;
        let key_start = header.saturating_add(etag_len);
        if key_start > raw.len() {
            return Err(CliError::usage("truncated Cloud Files placeholder ETag"));
        }
        let etag = if etag_len > 0 {
            let text = std::str::from_utf8(&raw[header..key_start])
                .map_err(|_| CliError::usage("non-UTF-8 Cloud Files placeholder ETag"))?
                .to_string();
            validate_etag(&text)?;
            Some(text)
        } else if is_dir {
            None
        } else {
            return Err(CliError::usage(
                "Cloud Files file placeholder missing required ETag",
            ));
        };
        let key = std::str::from_utf8(&raw[key_start..])
            .map_err(|_| CliError::usage("non-UTF-8 Cloud Files placeholder key"))?
            .to_string();
        validate_key(&key)?;
        Ok(Self { is_dir, key, etag })
    }
}

/// One directory entry synthesized from an S3 `ListObjectsV2` page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloudEntry {
    pub name: String,
    pub key: String,
    pub is_dir: bool,
    pub size: u64,
    pub modified_secs: i64,
    pub etag: Option<String>,
}

/// One byte range fetched from S3 and transferred into a Cloud Files placeholder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteChunk {
    pub offset: u64,
    pub length: u64,
}

impl ByteChunk {
    /// Formats the inclusive RFC 9110 `Range` header for `GetObject`.
    pub fn http_range(self) -> String {
        let end = self.offset.saturating_add(self.length).saturating_sub(1);
        format!("bytes={}-{end}", self.offset)
    }
}

/// Plans bounded, non-overlapping byte chunks covering `[offset, offset + length)` within `size`.
pub fn plan_chunks(offset: u64, length: u64, file_size: u64, chunk_size: u64) -> Vec<ByteChunk> {
    if length == 0 || offset >= file_size {
        return Vec::new();
    }
    let step = chunk_size.max(1);
    let end = offset.saturating_add(length).min(file_size);
    let mut chunks = Vec::new();
    let mut cursor = offset;
    while cursor < end {
        let remaining = end - cursor;
        let len = remaining.min(step);
        chunks.push(ByteChunk {
            offset: cursor,
            length: len,
        });
        cursor += len;
    }
    chunks
}

/// Normalizes a relative directory path beneath `base_prefix` into an S3 listing prefix.
pub fn dir_prefix(base_prefix: &str, relative_dir: &str) -> Result<String, CliError> {
    let base = clean_segments(base_prefix)?;
    let rel = clean_segments(relative_dir)?;
    let combined: Vec<&str> = base.into_iter().chain(rel).collect();
    if combined.is_empty() {
        Ok(String::new())
    } else {
        Ok(format!("{}/", combined.join("/")))
    }
}

/// Maps a sync-root-relative path (using `/` or `\`) to its full S3 object key.
pub fn object_key(base_prefix: &str, relative_path: &str) -> Result<String, CliError> {
    let base = clean_segments(base_prefix)?;
    let rel = clean_segments(relative_path)?;
    if rel.is_empty() {
        return Err(CliError::usage("empty relative object path"));
    }
    let combined: Vec<&str> = base.into_iter().chain(rel).collect();
    Ok(combined.join("/"))
}

/// Converts a Unix timestamp (seconds) into Windows FILETIME (100ns ticks since 1601-01-01).
pub fn unix_to_filetime(unix_secs: i64) -> i64 {
    unix_secs
        .saturating_add(WINDOWS_EPOCH_OFFSET)
        .max(0)
        .saturating_mul(TICKS_PER_SECOND)
}

/// Directory entry paired with its validated encoded Cloud Files identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedPlaceholder {
    pub entry: CloudEntry,
    pub identity: Vec<u8>,
}

/// Filters `entries` against `pattern` and drops any entry whose identity fails validation,
/// keeping every returned entry strictly paired with its encoded identity.
pub fn prepare_placeholders(entries: Vec<CloudEntry>, pattern: &str) -> Vec<PreparedPlaceholder> {
    let mut prepared = Vec::with_capacity(entries.len());
    for entry in entries {
        if !matches_pattern(&entry.name, pattern) {
            continue;
        }
        let Ok(identity) = (FileIdentity {
            is_dir: entry.is_dir,
            key: entry.key.clone(),
            etag: if entry.is_dir {
                None
            } else {
                entry.etag.clone()
            },
        })
        .encode() else {
            continue;
        };
        prepared.push(PreparedPlaceholder { entry, identity });
    }
    prepared
}

/// Verifies that a decoded placeholder identity still matches the current path beneath the sync
/// root so a stale placeholder binding can never hydrate or delete a different remote object.
pub fn binding_matches(identity: &FileIdentity, base_prefix: &str, relative_path: &str) -> bool {
    if identity.is_dir {
        let Ok(expected) = dir_prefix(base_prefix, relative_path) else {
            return false;
        };
        let actual = if identity.key.is_empty() || identity.key.ends_with('/') {
            identity.key.clone()
        } else {
            format!("{}/", identity.key)
        };
        actual == expected
    } else {
        object_key(base_prefix, relative_path).is_ok_and(|expected| expected == identity.key)
    }
}

/// Strips `sync_root` from `full` case-insensitively on path component boundaries without byte
/// slicing, returning the backslash-joined relative path when `full` lies inside `sync_root`.
pub fn relative_to_root(sync_root: &str, full: &str) -> Option<String> {
    let is_unc = |raw: &str| raw.starts_with(r"\\") || raw.starts_with("//");
    if is_unc(sync_root) != is_unc(full) {
        return None;
    }
    let root_parts: Vec<&str> = sync_root
        .split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .collect();
    let full_parts: Vec<&str> = full
        .split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .collect();
    if root_parts.is_empty() || full_parts.len() < root_parts.len() {
        return None;
    }
    for (root_part, full_part) in root_parts.iter().zip(full_parts.iter()) {
        if root_part.to_lowercase() != full_part.to_lowercase() {
            return None;
        }
    }
    Some(full_parts[root_parts.len()..].join("\\"))
}

/// One record of a `ReadDirectoryChangesW` buffer: its action code and its UTF-16 name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEvent {
    pub action: u32,
    pub name: Vec<u16>,
}

/// Parses the little-endian `FILE_NOTIFY_INFORMATION` records of a filled buffer field by field,
/// so a final record shorter than the padded struct still counts. A record whose name leaves the
/// buffer is skipped; a zero or out-of-buffer link ends the walk.
pub fn parse_notify(bytes: &[u8]) -> Vec<DirEvent> {
    let mut events = Vec::new();
    let mut offset = 0usize;
    while let Some(header) = offset
        .checked_add(NOTIFY_HEADER)
        .and_then(|end| bytes.get(offset..end))
    {
        let &[next, action, length] = header.as_chunks::<4>().0 else {
            break;
        };
        let [next, length] = [next, length].map(|word| u32::from_le_bytes(word) as usize);
        let start = offset + NOTIFY_HEADER;
        let name = start
            .checked_add(length)
            .and_then(|end| bytes.get(start..end));
        if let Some(name) = name.filter(|name| !name.is_empty() && name.len().is_multiple_of(2)) {
            let units = name.as_chunks::<2>().0.iter();
            events.push(DirEvent {
                action: u32::from_le_bytes(action),
                name: units.map(|pair| u16::from_le_bytes(*pair)).collect(),
            });
        }
        match offset.checked_add(next) {
            Some(after) if next > 0 => offset = after,
            _ => break,
        }
    }
    events
}

/// The USN of the `USN_RECORD_V2` at the start of `bytes`, or `None` for another major version or
/// a declared length that is shorter than the fixed fields or longer than the bytes.
pub fn record_usn(bytes: &[u8]) -> Option<i64> {
    let length = u32::from_le_bytes(*bytes.first_chunk::<4>()?) as usize;
    let major = u16::from_le_bytes(*bytes.get(4..)?.first_chunk::<2>()?);
    let usn = i64::from_le_bytes(*bytes.get(24..)?.first_chunk::<8>()?);
    let fits = (USN_NAME_OFFSET..=bytes.len()).contains(&length);
    (major == 2 && fits).then_some(usn)
}

/// The range `offset..offset + length` of a Cloud Files info answer when the `returned` bytes
/// cover it; a header check passes a zero length.
pub fn written_span(returned: usize, offset: usize, length: usize) -> Option<Range<usize>> {
    let end = offset.checked_add(length)?;
    (end <= returned).then_some(offset..end)
}

/// Matches a filename against a Windows `FetchPlaceholders` wildcard pattern (`*` and `?`).
pub fn matches_pattern(name: &str, pattern: &str) -> bool {
    let trimmed = pattern.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "*.*" {
        return true;
    }
    let name: Vec<char> = name.to_lowercase().chars().collect();
    let pattern: Vec<char> = trimmed.to_lowercase().chars().collect();
    wildcard_match(&name, &pattern)
}

fn wildcard_match(text: &[char], pattern: &[char]) -> bool {
    let (mut text_index, mut pattern_index) = (0usize, 0usize);
    let mut star: Option<usize> = None;
    let mut match_index = 0usize;
    while text_index < text.len() {
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == '?' || pattern[pattern_index] == text[text_index])
        {
            text_index += 1;
            pattern_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == '*' {
            star = Some(pattern_index);
            match_index = text_index;
            pattern_index += 1;
        } else if let Some(star_index) = star {
            pattern_index = star_index + 1;
            match_index += 1;
            text_index = match_index;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == '*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

/// Returns true when `etag` is a non-empty strong ETag without control characters.
pub fn is_strong_etag(etag: &str) -> bool {
    let trimmed = etag.trim();
    !trimmed.is_empty()
        && !trimmed.starts_with("W/")
        && !trimmed.starts_with("w/")
        && !trimmed.contains(['\0', '\r', '\n'])
}

fn validate_etag(etag: &str) -> Result<(), CliError> {
    if !is_strong_etag(etag) {
        return Err(CliError::usage(
            "Cloud Files placeholder requires a non-empty strong ETag",
        ));
    }
    Ok(())
}

fn validate_key(key: &str) -> Result<(), CliError> {
    if key.contains('\0') || key.contains('\\') {
        return Err(CliError::usage(format!(
            "unsupported character in object key: {key}"
        )));
    }
    for segment in key.split('/') {
        if segment == ".." {
            return Err(CliError::usage(format!(
                "path traversal rejected in object key: {key}"
            )));
        }
    }
    Ok(())
}

fn clean_segments(raw: &str) -> Result<Vec<&str>, CliError> {
    if raw.contains('\0') {
        return Err(CliError::usage("null byte in mount path"));
    }
    let mut segments = Vec::new();
    for segment in raw.split(['/', '\\']) {
        match segment {
            "" | "." => continue,
            ".." => {
                return Err(CliError::usage(format!(
                    "path traversal rejected in mount path: {raw}"
                )));
            }
            part => segments.push(part),
        }
    }
    Ok(segments)
}

/// Phase of a durable Cloud Files rename journal entry across S3 and NTFS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RenamePhase {
    /// Logged before `CopyObject(If-None-Match: *)`; target creation is unconfirmed after crash.
    CopyPending,
    /// `CopyObject` created `target_key` with `target_etag`; source delete has not finished yet.
    DeletePending { target_etag: String },
    /// Remote S3 rename finished with `target_identity`; local NTFS placeholder rebind remains.
    LocalPending { target_identity: Vec<u8> },
    /// Rollback copied `target_key` back to `source_key`; target cleanup and source rebind remain.
    RollbackPending {
        target_etag: String,
        source_identity: Vec<u8>,
    },
}

/// Durable journal record for a Windows Cloud Files rename across S3 and NTFS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRebind {
    pub source_path: PathBuf,
    pub target_path: PathBuf,
    pub source_key: String,
    pub target_key: String,
    pub source_etag: String,
    pub preserve_in_sync: bool,
    pub file_id: i64,
    pub phase: RenamePhase,
    #[serde(default)]
    pub completed: bool,
}

/// Durable journal record for a Windows Cloud Files deletion deferred until NTFS confirms removal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingDelete {
    pub path: PathBuf,
    pub key: String,
    pub is_dir: bool,
    pub etag: Option<String>,
    #[serde(default)]
    pub version_id: Option<String>,
    pub file_id: i64,
    #[serde(default)]
    pub completed: bool,
}

/// Phase of a durable local-to-S3 upload journal entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadPhase {
    /// PUT sent with `expected_etag` under `base_etag` (`None` = create-only) before response.
    InFlight {
        base_etag: Option<String>,
        expected_etag: String,
        size: u64,
        #[serde(default)]
        stage_path: Option<PathBuf>,
    },
    /// Server confirmed commit with `etag`; local placeholder identity still needs updating.
    Committed { etag: String },
}

/// Durable record of an in-flight or committed S3 upload for crash and second-save recovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingUpload {
    pub path: PathBuf,
    pub key: String,
    pub file_id: i64,
    pub phase: UploadPhase,
}

/// Durable journal record of an interrupted pinned-placeholder content replacement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRefresh {
    pub path: PathBuf,
    pub key: String,
    pub file_id: i64,
    pub old_etag: String,
    pub new_etag: String,
    pub size: u64,
    pub modified_secs: i64,
    pub staged_path: PathBuf,
    #[serde(default)]
    pub base_usn: Option<i64>,
    #[serde(default)]
    pub base_size: Option<u64>,
}

/// Builds the sync root identity binding `sync_root` to its exact remote bucket placement.
pub fn cloud_root_id(remote_id: &str, sync_root: &Path) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-sync-root-v2:");
    hasher.update(remote_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(sync_root.to_string_lossy().to_lowercase().as_bytes());
    let mut out = b"aruna-sync-root-v2:".to_vec();
    out.extend_from_slice(hasher.finalize().as_bytes());
    out
}

/// Returns the per-root journal file path under `state_dir` storing pending rename rebinds.
pub fn rebind_store_path(state_dir: &Path, root_id: &[u8]) -> PathBuf {
    let hex = blake3::hash(root_id).to_hex();
    state_dir.join(format!("rebinds-{}.json", &hex[..32]))
}

/// Returns the per-root journal file path under `state_dir` storing pending deletions.
pub fn delete_store_path(state_dir: &Path, root_id: &[u8]) -> PathBuf {
    let hex = blake3::hash(root_id).to_hex();
    state_dir.join(format!("deletes-{}.json", &hex[..32]))
}

/// Returns the per-root journal file path under `state_dir` storing pending upload handoffs.
pub fn upload_store_path(state_dir: &Path, root_id: &[u8]) -> PathBuf {
    let hex = blake3::hash(root_id).to_hex();
    state_dir.join(format!("uploads-{}.json", &hex[..32]))
}

/// Returns the per-root journal file path under `state_dir` storing pending pinned refreshes.
pub fn refresh_store_path(state_dir: &Path, root_id: &[u8]) -> PathBuf {
    let hex = blake3::hash(root_id).to_hex();
    state_dir.join(format!("refreshes-{}.json", &hex[..32]))
}

/// Returns the durable staged replacement file path under `state_dir` for one pinned refresh.
pub fn refresh_stage_path(state_dir: &Path, root_id: &[u8], entry_key: &str) -> PathBuf {
    stage_file_path(state_dir, root_id, "refresh", entry_key)
}

/// Returns the durable staged snapshot file path under `state_dir` for one in-flight upload.
pub fn upload_stage_path(state_dir: &Path, root_id: &[u8], entry_key: &str) -> PathBuf {
    stage_file_path(state_dir, root_id, "upload", entry_key)
}

fn stage_file_path(state_dir: &Path, root_id: &[u8], kind: &str, entry_key: &str) -> PathBuf {
    let mut hasher = blake3::Hasher::new();
    hasher.update(root_id);
    hasher.update(&[0]);
    hasher.update(entry_key.as_bytes());
    let hex = hasher.finalize().to_hex();
    state_dir.join(format!("{kind}-{}.part", &hex[..32]))
}

/// Loads persisted rename rebinds and marks them completed since prior OS IRPs end on exit.
pub fn load_rebinds(path: &Path) -> Result<HashMap<String, PendingRebind>, CliError> {
    let mut rebinds: HashMap<String, PendingRebind> = load_journal(path, "rebind")?;
    for entry in rebinds.values_mut() {
        entry.completed = true;
    }
    Ok(rebinds)
}

/// Atomically persists pending rename rebinds, removing the store file once the map is empty.
pub fn save_rebinds(path: &Path, rebinds: &HashMap<String, PendingRebind>) -> Result<(), CliError> {
    save_journal(path, rebinds)
}

/// Loads persisted pending deletions and marks them completed since prior OS IRPs end on exit.
pub fn load_deletes(path: &Path) -> Result<HashMap<String, PendingDelete>, CliError> {
    let mut deletes: HashMap<String, PendingDelete> = load_journal(path, "delete")?;
    for entry in deletes.values_mut() {
        entry.completed = true;
    }
    Ok(deletes)
}

/// Atomically persists pending deletions, removing the store file once the map is empty.
pub fn save_deletes(path: &Path, deletes: &HashMap<String, PendingDelete>) -> Result<(), CliError> {
    save_journal(path, deletes)
}

/// Loads persisted pending upload handoffs whose remote ETag must be carried into the next upload.
pub fn load_uploads(path: &Path) -> Result<HashMap<String, PendingUpload>, CliError> {
    load_journal(path, "upload")
}

/// Atomically persists pending upload handoffs, removing the store file once the map is empty.
pub fn save_uploads(path: &Path, uploads: &HashMap<String, PendingUpload>) -> Result<(), CliError> {
    save_journal(path, uploads)
}

/// Loads persisted interrupted pinned-placeholder refreshes that must complete before user sync.
pub fn load_refreshes(path: &Path) -> Result<HashMap<String, PendingRefresh>, CliError> {
    load_journal(path, "refresh")
}

/// Atomically persists pending pinned-placeholder refreshes, removing the file once empty.
pub fn save_refreshes(
    path: &Path,
    refreshes: &HashMap<String, PendingRefresh>,
) -> Result<(), CliError> {
    save_journal(path, refreshes)
}

fn load_journal<T: for<'de> Deserialize<'de>>(
    path: &Path,
    kind: &str,
) -> Result<HashMap<String, T>, CliError> {
    let raw = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(error.into()),
    };
    serde_json::from_slice(&raw).map_err(|error| {
        CliError::Io(std::io::Error::other(format!(
            "corrupt Cloud Files {kind} store {}: {error}",
            path.display()
        )))
    })
}

fn save_journal<T: Serialize>(path: &Path, entries: &HashMap<String, T>) -> Result<(), CliError> {
    if entries.is_empty() {
        return match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        };
    }
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let bytes =
        serde_json::to_vec(entries).map_err(|error| CliError::Io(std::io::Error::other(error)))?;
    let mut temp = NamedTempFile::new_in(parent)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(path)
        .map_err(|error| CliError::Io(error.error))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_identities() {
        let id = FileIdentity {
            is_dir: false,
            key: "raw/sample.csv".to_string(),
            etag: Some("\"abc123\"".to_string()),
        };
        let encoded = id.encode().unwrap();
        assert_eq!(&encoded[..4], IDENTITY_MAGIC);
        assert_eq!(FileIdentity::decode(&encoded).unwrap(), id);

        let root = FileIdentity {
            is_dir: true,
            key: String::new(),
            etag: None,
        };
        assert_eq!(FileIdentity::decode(&root.encode().unwrap()).unwrap(), root);
        assert!(FileIdentity::decode(b"BAD!0\x00\x00x").is_err());
        assert!(FileIdentity::decode(b"ACF2\x02\x00\x00x").is_err());
        assert!(FileIdentity::decode(b"ACF2\x00\x00\x05a").is_err());
        assert!(FileIdentity::decode(b"ACF2\x00\x00\x00a.txt").is_err());
        assert!(
            FileIdentity {
                is_dir: false,
                key: "a.txt".to_string(),
                etag: None,
            }
            .encode()
            .is_err()
        );
        assert!(
            FileIdentity {
                is_dir: false,
                key: "../escape".to_string(),
                etag: None,
            }
            .encode()
            .is_err()
        );
        assert!(
            FileIdentity {
                is_dir: false,
                key: "a.txt".to_string(),
                etag: Some("bad\netag".to_string()),
            }
            .encode()
            .is_err()
        );
        assert!(
            FileIdentity {
                is_dir: false,
                key: "a.txt".to_string(),
                etag: Some(String::new()),
            }
            .encode()
            .is_err()
        );
        assert!(
            FileIdentity {
                is_dir: false,
                key: "a.txt".to_string(),
                etag: Some("W/\"weak\"".to_string()),
            }
            .encode()
            .is_err()
        );
        assert!(
            FileIdentity {
                is_dir: false,
                key: "a".repeat(MAX_IDENTITY_BYTES),
                etag: None,
            }
            .encode()
            .is_err()
        );
    }

    #[test]
    fn plans_hydration_chunks() {
        let chunks = plan_chunks(0, 25, 22, 10);
        assert_eq!(
            chunks,
            vec![
                ByteChunk {
                    offset: 0,
                    length: 10
                },
                ByteChunk {
                    offset: 10,
                    length: 10
                },
                ByteChunk {
                    offset: 20,
                    length: 2
                },
            ]
        );
        assert_eq!(chunks[0].http_range(), "bytes=0-9");
        assert_eq!(chunks[2].http_range(), "bytes=20-21");
        assert!(plan_chunks(22, 10, 22, 10).is_empty());
        assert!(plan_chunks(0, 0, 22, 10).is_empty());
    }

    #[test]
    fn maps_relative_keys() {
        assert_eq!(dir_prefix("", "").unwrap(), "");
        assert_eq!(dir_prefix("raw/", r"run1\sub").unwrap(), "raw/run1/sub/");
        assert_eq!(
            object_key("raw/", r"run1\data.parquet").unwrap(),
            "raw/run1/data.parquet"
        );
        assert!(object_key("raw/", "").is_err());
        assert!(object_key("raw/", r"..\secret").is_err());
    }

    #[test]
    fn converts_filetime_epoch() {
        assert_eq!(unix_to_filetime(0), 116_444_736_000_000_000);
        assert_eq!(unix_to_filetime(-WINDOWS_EPOCH_OFFSET), 0);
    }

    #[test]
    fn matches_windows_wildcards() {
        assert!(matches_pattern("report.csv", "*"));
        assert!(matches_pattern("report.csv", "*.*"));
        assert!(matches_pattern("Report.CSV", "*.csv"));
        assert!(matches_pattern("a1.txt", "a?.txt"));
        assert!(!matches_pattern("a12.txt", "a?.txt"));
        assert!(!matches_pattern("report.tsv", "*.csv"));
    }

    #[test]
    fn prepares_paired_entries() {
        let entries = vec![
            CloudEntry {
                name: "a.csv".to_string(),
                key: "a.csv".to_string(),
                is_dir: false,
                size: 10,
                modified_secs: 1,
                etag: Some("\"e1\"".to_string()),
            },
            CloudEntry {
                name: "bad.csv".to_string(),
                key: "../escape.csv".to_string(),
                is_dir: false,
                size: 20,
                modified_secs: 2,
                etag: Some("\"e2\"".to_string()),
            },
            CloudEntry {
                name: "b.csv".to_string(),
                key: "b.csv".to_string(),
                is_dir: false,
                size: 30,
                modified_secs: 3,
                etag: Some("\"e3\"".to_string()),
            },
        ];
        let prepared = prepare_placeholders(entries, "*.csv");
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].entry.name, "a.csv");
        assert_eq!(prepared[0].entry.size, 10);
        let first = FileIdentity::decode(&prepared[0].identity).unwrap();
        assert_eq!(
            (first.key.as_str(), first.etag.as_deref()),
            ("a.csv", Some("\"e1\""))
        );
        assert_eq!(prepared[1].entry.name, "b.csv");
        assert_eq!(prepared[1].entry.size, 30);
        let second = FileIdentity::decode(&prepared[1].identity).unwrap();
        assert_eq!(
            (second.key.as_str(), second.etag.as_deref()),
            ("b.csv", Some("\"e3\""))
        );
    }

    #[test]
    fn verifies_placeholder_binding() {
        let file = FileIdentity {
            is_dir: false,
            key: "raw/new.csv".to_string(),
            etag: Some("\"e1\"".to_string()),
        };
        assert!(binding_matches(&file, "raw/", "new.csv"));
        assert!(!binding_matches(&file, "raw/", "old.csv"));
        let folder = FileIdentity {
            is_dir: true,
            key: "raw/sub/".to_string(),
            etag: None,
        };
        assert!(binding_matches(&folder, "raw/", "sub"));
        assert!(!binding_matches(&folder, "raw/", "other"));
    }

    #[test]
    fn strips_unicode_root() {
        assert_eq!(
            relative_to_root(r"C:\Users\ÄÖÜ\Aruna", r"c:\users\äöü\aruna\sub\café.csv").as_deref(),
            Some(r"sub\café.csv")
        );
        assert_eq!(
            relative_to_root(r"C:\Users\İ\Aruna", r"c:\users\i̇\aruna\a.txt").as_deref(),
            Some("a.txt")
        );
        assert_eq!(
            relative_to_root(r"C:\Users\Me\Aruna\", r"C:\Users\Me\Aruna").as_deref(),
            Some("")
        );
        assert_eq!(
            relative_to_root(r"C:\Users\Me\Aruna", r"C:\Users\Me\Aruna2\x.txt"),
            None
        );
        assert_eq!(
            relative_to_root(r"\\server\share\root", r"C:\server\share\root\a.txt"),
            None
        );
    }

    #[test]
    fn roundtrips_rebinds() {
        let root_a = cloud_root_id("node\0n1\0g1\0data\0", Path::new(r"C:\Aruna\Data"));
        let root_b = cloud_root_id("node\0n2\0g1\0data\0", Path::new(r"C:\Aruna\Data"));
        let root_same = cloud_root_id("node\0n1\0g1\0data\0", Path::new(r"c:\aruna\data"));
        assert_ne!(root_a, root_b);
        assert_eq!(root_a, root_same);

        let dir = tempfile::tempdir().unwrap();
        let store = rebind_store_path(dir.path(), &root_a);
        assert!(load_rebinds(&store).unwrap().is_empty());

        let mut map = HashMap::new();
        map.insert(
            r"c:\aruna\data\new.csv".to_string(),
            PendingRebind {
                source_path: PathBuf::from(r"C:\Aruna\Data\old.csv"),
                target_path: PathBuf::from(r"C:\Aruna\Data\new.csv"),
                source_key: "old.csv".to_string(),
                target_key: "new.csv".to_string(),
                source_etag: "\"e0\"".to_string(),
                preserve_in_sync: true,
                file_id: 42,
                phase: RenamePhase::LocalPending {
                    target_identity: b"ACF2\x00\x00\x04\"e1\"new.csv".to_vec(),
                },
                completed: false,
            },
        );
        save_rebinds(&store, &map).unwrap();
        assert!(store.exists());

        let loaded = load_rebinds(&store).unwrap();
        assert_eq!(loaded.len(), 1);
        let entry = loaded.get(r"c:\aruna\data\new.csv").unwrap();
        assert_eq!(entry.file_id, 42);
        assert_eq!(entry.source_key, "old.csv");
        assert_eq!(entry.target_key, "new.csv");
        assert!(entry.preserve_in_sync);
        assert!(entry.completed);

        map.insert(
            r"c:\aruna\data\rollback.csv".to_string(),
            PendingRebind {
                source_path: PathBuf::from(r"C:\Aruna\Data\a.csv"),
                target_path: PathBuf::from(r"C:\Aruna\Data\rollback.csv"),
                source_key: "a.csv".to_string(),
                target_key: "rollback.csv".to_string(),
                source_etag: "\"s0\"".to_string(),
                preserve_in_sync: false,
                file_id: 43,
                phase: RenamePhase::RollbackPending {
                    target_etag: "\"t1\"".to_string(),
                    source_identity: b"ACF2\x00\x00\x04\"s1\"a.csv".to_vec(),
                },
                completed: true,
            },
        );
        save_rebinds(&store, &map).unwrap();
        let loaded_two = load_rebinds(&store).unwrap();
        assert_eq!(loaded_two.len(), 2);
        assert!(matches!(
            loaded_two.get(r"c:\aruna\data\rollback.csv").unwrap().phase,
            RenamePhase::RollbackPending { .. }
        ));

        save_rebinds(&store, &HashMap::new()).unwrap();
        assert!(!store.exists());

        let del_store = delete_store_path(dir.path(), &root_a);
        assert!(load_deletes(&del_store).unwrap().is_empty());
        let mut del_map = HashMap::new();
        del_map.insert(
            r"c:\aruna\data\gone.csv".to_string(),
            PendingDelete {
                path: PathBuf::from(r"C:\Aruna\Data\gone.csv"),
                key: "gone.csv".to_string(),
                is_dir: false,
                etag: Some("\"d1\"".to_string()),
                version_id: Some("01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string()),
                file_id: 99,
                completed: false,
            },
        );
        save_deletes(&del_store, &del_map).unwrap();
        let loaded_del = load_deletes(&del_store).unwrap();
        let del_entry = loaded_del.get(r"c:\aruna\data\gone.csv").unwrap();
        assert_eq!(del_entry.file_id, 99);
        assert_eq!(del_entry.etag.as_deref(), Some("\"d1\""));
        assert_eq!(
            del_entry.version_id.as_deref(),
            Some("01ARZ3NDEKTSV4RRFFQ69G5FAV")
        );
        assert!(del_entry.completed);
        save_deletes(&del_store, &HashMap::new()).unwrap();
        assert!(!del_store.exists());

        let up_store = upload_store_path(dir.path(), &root_a);
        assert!(load_uploads(&up_store).unwrap().is_empty());
        let up_stage = upload_stage_path(dir.path(), &root_a, r"c:\aruna\data\edit.csv");
        let mut up_map = HashMap::new();
        up_map.insert(
            r"c:\aruna\data\edit.csv".to_string(),
            PendingUpload {
                path: PathBuf::from(r"C:\Aruna\Data\edit.csv"),
                key: "edit.csv".to_string(),
                file_id: 77,
                phase: UploadPhase::InFlight {
                    base_etag: Some("\"e1\"".to_string()),
                    expected_etag: "\"e2\"".to_string(),
                    size: 128,
                    stage_path: Some(up_stage.clone()),
                },
            },
        );
        save_uploads(&up_store, &up_map).unwrap();
        let loaded_up = load_uploads(&up_store).unwrap();
        let up_entry = loaded_up.get(r"c:\aruna\data\edit.csv").unwrap();
        assert_eq!(up_entry.file_id, 77);
        assert_eq!(
            up_entry.phase,
            UploadPhase::InFlight {
                base_etag: Some("\"e1\"".to_string()),
                expected_etag: "\"e2\"".to_string(),
                size: 128,
                stage_path: Some(up_stage),
            }
        );
        save_uploads(&up_store, &HashMap::new()).unwrap();
        assert!(!up_store.exists());

        let ref_store = refresh_store_path(dir.path(), &root_a);
        assert!(load_refreshes(&ref_store).unwrap().is_empty());
        let stage = refresh_stage_path(dir.path(), &root_a, r"c:\aruna\data\pin.csv");
        let mut ref_map = HashMap::new();
        ref_map.insert(
            r"c:\aruna\data\pin.csv".to_string(),
            PendingRefresh {
                path: PathBuf::from(r"C:\Aruna\Data\pin.csv"),
                key: "pin.csv".to_string(),
                file_id: 88,
                old_etag: "\"p1\"".to_string(),
                new_etag: "\"p2\"".to_string(),
                size: 42,
                modified_secs: 1_700_000_000,
                staged_path: stage.clone(),
                base_usn: Some(4096),
                base_size: Some(12),
            },
        );
        save_refreshes(&ref_store, &ref_map).unwrap();
        let loaded_ref = load_refreshes(&ref_store).unwrap();
        let ref_entry = loaded_ref.get(r"c:\aruna\data\pin.csv").unwrap();
        assert_eq!(ref_entry.file_id, 88);
        assert_eq!(ref_entry.new_etag, "\"p2\"");
        assert_eq!(ref_entry.staged_path, stage);
        assert_eq!(ref_entry.base_usn, Some(4096));
        assert_eq!(ref_entry.base_size, Some(12));
        save_refreshes(&ref_store, &HashMap::new()).unwrap();
        assert!(!ref_store.exists());
    }

    #[test]
    fn refuses_unsafe_segments() {
        // Mount paths drop empty and `.` parts but never accept `..` or a NUL byte.
        assert_eq!(
            object_key("/raw//", r".\run1/./sub\\a.csv").unwrap(),
            "raw/run1/sub/a.csv"
        );
        assert_eq!(dir_prefix("raw", "./").unwrap(), "raw/");
        assert!(dir_prefix("raw/", "sub/../..").is_err());
        assert!(dir_prefix("raw/../other", "").is_err());
        assert!(object_key("raw/", "a\0b.csv").is_err());
        assert!(object_key("raw/", r".\./").is_err());
    }

    #[test]
    fn maps_mixed_roots() {
        // Roots match whole parts of drive, POSIX and UNC paths, with either separator.
        let map = |root: &str, full: &str| relative_to_root(root, full);
        assert_eq!(
            map("/home/u/Aruna", "/home/u/Aruna/a/b.txt").as_deref(),
            Some(r"a\b.txt")
        );
        assert_eq!(
            map(r"C:\Aruna", "c:/aruna/sub/x.csv").as_deref(),
            Some(r"sub\x.csv")
        );
        assert_eq!(
            map(r"\\server\share", "//SERVER/share/x").as_deref(),
            Some("x")
        );
        assert_eq!(map(r"C:\", r"C:\x").as_deref(), Some("x"));
        assert_eq!(map("/", "/etc/passwd"), None);
        assert_eq!(map(r"C:\Aruna\sub", r"C:\Aruna"), None);
        assert_eq!(map(r"D:\Aruna", r"C:\Aruna\x"), None);
        // Callers strip the verbatim prefix first; a verbatim root never matches a plain path.
        assert_eq!(map(r"\\?\C:\Aruna", r"C:\Aruna\x"), None);
    }

    #[test]
    fn clamps_filetime_range() {
        // Times outside the FILETIME range clamp instead of wrapping into a wrong date.
        assert_eq!(unix_to_filetime(i64::MIN), 0);
        assert_eq!(unix_to_filetime(-WINDOWS_EPOCH_OFFSET - 1), 0);
        assert_eq!(unix_to_filetime(i64::MAX), i64::MAX);
        assert_eq!(unix_to_filetime(1), 116_444_736_010_000_000);
    }

    #[test]
    fn rejects_corrupt_journal() {
        // A damaged journal stops the mount and names its kind; an empty map removes the file.
        let dir = tempfile::tempdir().unwrap();
        let store = delete_store_path(dir.path(), b"root");
        std::fs::write(&store, b"{not json").unwrap();
        let error = load_deletes(&store).unwrap_err();
        assert!(error.to_string().contains("delete store"), "{error}");
        save_deletes(&store, &HashMap::new()).unwrap();
        assert!(!store.exists());
        save_deletes(&store, &HashMap::new()).unwrap();
    }

    #[test]
    fn separates_stage_files() {
        // Each journal and staged file gets its own name, so no kind overwrites another.
        let dir = Path::new("state");
        let root = b"root".as_slice();
        let paths = [
            rebind_store_path(dir, root),
            delete_store_path(dir, root),
            upload_store_path(dir, root),
            refresh_store_path(dir, root),
            refresh_stage_path(dir, root, "k"),
            upload_stage_path(dir, root, "k"),
            upload_stage_path(dir, root, "K"),
            upload_stage_path(dir, b"other", "k"),
        ];
        let unique: std::collections::HashSet<&PathBuf> = paths.iter().collect();
        assert_eq!(unique.len(), paths.len());
        assert!(paths.iter().all(|path| path.parent() == Some(dir)));
    }

    fn notify_record(next: u32, action: u32, name: &str) -> Vec<u8> {
        let units: Vec<u8> = name.encode_utf16().flat_map(u16::to_le_bytes).collect();
        let mut record = [next, action, units.len() as u32]
            .map(u32::to_le_bytes)
            .concat();
        record.extend(units);
        record
    }

    fn event(action: u32, name: &str) -> DirEvent {
        DirEvent {
            action,
            name: name.encode_utf16().collect(),
        }
    }

    #[test]
    fn parses_short_record() {
        // A last record of 14 bytes, shorter than the padded 16-byte struct, is still read.
        let mut bytes = notify_record(16, 1, "ab");
        bytes.extend(notify_record(0, 3, "\u{e4}"));
        assert_eq!(bytes.len(), 30);
        assert_eq!(
            parse_notify(&bytes),
            vec![event(1, "ab"), event(3, "\u{e4}")]
        );
        assert_eq!(parse_notify(&bytes[..11]), Vec::new());
        assert_eq!(parse_notify(&[]), Vec::new());
    }

    #[test]
    fn skips_broken_records() {
        // Names that leave the buffer or have an odd length are skipped; bad links end the walk.
        let mut long_name = notify_record(16, 1, "ab");
        long_name[8..12].copy_from_slice(&100u32.to_le_bytes());
        let mut odd_name = notify_record(20, 1, "abcd");
        odd_name[8..12].copy_from_slice(&3u32.to_le_bytes());
        let bytes = [long_name, odd_name, notify_record(0, 5, "ok")].concat();
        assert_eq!(parse_notify(&bytes), vec![event(5, "ok")]);
        let beyond = [notify_record(u32::MAX, 1, "a"), notify_record(0, 1, "b")].concat();
        assert_eq!(parse_notify(&beyond), vec![event(1, "a")]);
        let ended = [notify_record(0, 1, "a"), notify_record(0, 1, "b")].concat();
        assert_eq!(parse_notify(&ended), vec![event(1, "a")]);
    }

    #[test]
    fn reads_usn_record() {
        // Only a V2 record whose length covers the fixed fields and fits the bytes gives a USN.
        let record = |length: u32, major: u16| {
            let mut bytes = vec![0u8; 64];
            bytes[..4].copy_from_slice(&length.to_le_bytes());
            bytes[4..6].copy_from_slice(&major.to_le_bytes());
            bytes[24..32].copy_from_slice(&42i64.to_le_bytes());
            bytes
        };
        assert_eq!(record_usn(&record(64, 2)), Some(42));
        assert_eq!(record_usn(&record(60, 2)), Some(42));
        assert_eq!(record_usn(&record(64, 3)), None);
        assert_eq!(record_usn(&record(65, 2)), None);
        assert_eq!(record_usn(&record(59, 2)), None);
        assert_eq!(record_usn(&record(64, 2)[..32]), None);
        assert_eq!(record_usn(&[]), None);
    }

    #[test]
    fn checks_written_spans() {
        // A header or identity counts only when the returned bytes cover all of it.
        assert_eq!(written_span(100, 80, 20), Some(80..100));
        assert_eq!(written_span(100, 80, 21), None);
        assert_eq!(written_span(80, 80, 0), Some(80..80));
        assert_eq!(written_span(79, 80, 0), None);
        assert_eq!(written_span(usize::MAX, 1, usize::MAX), None);
    }
}
