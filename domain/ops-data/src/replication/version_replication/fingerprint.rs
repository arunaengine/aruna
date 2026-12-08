//! The fingerprint of a reference version's source metadata and handling.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::errors::ConversionError;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::sync_relationship::ReferenceHandling;
use serde::Serialize;
use std::time::SystemTime;

#[derive(Serialize)]
struct ReferenceFingerprint<'a> {
    metadata: ReferenceMetadata<'a>,
    handling: ReferenceHandling,
}

#[derive(Serialize)]
struct ReferenceMetadata<'a> {
    content_length: u64,
    content_type: &'a Option<String>,
    etag: &'a Option<String>,
    last_modified: &'a Option<SystemTime>,
    source_version: &'a Option<String>,
}

pub(super) fn reference_fingerprint(
    metadata: &SourceMetadata,
    handling: ReferenceHandling,
) -> Result<[u8; 32], ConversionError> {
    let value = ReferenceFingerprint {
        metadata: ReferenceMetadata {
            content_length: metadata.content_length,
            content_type: &metadata.content_type,
            etag: &metadata.etag,
            last_modified: &metadata.last_modified,
            source_version: &metadata.source_version,
        },
        handling,
    };
    Ok(*blake3::hash(&postcard::to_allocvec(&value)?).as_bytes())
}
