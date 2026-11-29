//! Platform-independent model for Windows Cloud Files placeholders, identities and ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::io::Write;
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
}

