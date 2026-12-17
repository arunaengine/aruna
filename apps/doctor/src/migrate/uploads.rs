//! Deletes stale multipart rows and queues the stored blobs of their parts for deletion; rows it
//! cannot read stay and are listed as unknown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::row_note;
use crate::explorer::ExplorerError;
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE};
use aruna_core::structs::storage::blob::{BackendLocation, BlobCleanupWork};
use aruna_core::structs::storage::multipart::{MultipartPart, MultipartPartKey, MultipartUpload};
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::time::SystemTime;
use ulid::Ulid;

/// Upload and part rows to remove, and a delete row per stored part blob: the reconcile rows
/// that once named those blobs may have drained already.
pub(super) struct UploadCleanup {
    pub(super) scanned: usize,
    pub(super) uploads: Vec<Vec<u8>>,
    pub(super) parts: Vec<Vec<u8>>,
    pub(super) blob_deletes: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A part record from before parts kept their provider ETag.
#[derive(Deserialize)]
struct LegacyPart {
    _part_number: u16,
    location: BackendLocation,
    _created_at: SystemTime,
}

/// The part's own blob; an in-place part has none, its provider upload held the bytes. A part
/// of neither the current nor the legacy layout answers the current decode error.
fn part_blob(value: &[u8]) -> Result<Option<BackendLocation>, ConversionError> {
    let location = match MultipartPart::from_bytes(value) {
        Ok(part) => part.location,
        Err(error) => match postcard::from_bytes::<LegacyPart>(value) {
            Ok(legacy) => legacy.location,
            Err(_) => return Err(error),
        },
    };
    Ok((!location.partial).then_some(location))
}

/// An upload row that does not decode goes to `unknown` and keeps its parts, and so does a part
/// row that does not decode; no blob of either is queued.
pub(super) fn stale_uploads(
    db: &OptimisticTxDatabase,
    uploads: &OptimisticTxKeyspace,
    parts: &OptimisticTxKeyspace,
    unknown: &mut Vec<String>,
) -> Result<UploadCleanup, ExplorerError> {
    let read = db.read_tx();
    let mut cleanup = UploadCleanup {
        scanned: 0,
        uploads: Vec::new(),
        parts: Vec::new(),
        blob_deletes: Vec::new(),
    };
    let (mut live, mut unread) = (BTreeSet::new(), BTreeSet::new());
    for entry in read.iter(uploads) {
        let (key, value) = entry.into_inner()?;
        cleanup.scanned += 1;
        match MultipartUpload::from_bytes(&value) {
            Ok(upload) if upload.upload_id.to_bytes() == key.as_ref() => {
                live.insert(upload.upload_id);
            }
            Ok(_) => cleanup.uploads.push(key.to_vec()),
            Err(error) => {
                unknown.push(row_note(UPLOAD_KEYSPACE, &key, error));
                unread.insert(key.to_vec());
            }
        }
    }
    for entry in read.iter(parts) {
        let (key, value) = entry.into_inner()?;
        let (part, blob) = match (MultipartPartKey::from_bytes(&key), part_blob(&value)) {
            (Ok(part), Ok(blob)) => (part, blob),
            (Err(error), _) | (_, Err(error)) => {
                unknown.push(row_note(UPLOAD_PART_KEYSPACE, &key, error));
                continue;
            }
        };
        let owned = MultipartPart::from_bytes(&value).is_ok() && live.contains(&part.upload_id);
        if !owned && !unread.contains(part.upload_id.to_bytes().as_slice()) {
            cleanup.parts.push(key.to_vec());
            if let Some(location) = blob {
                let row = BlobCleanupWork::DeleteBlob { location }
                    .to_bytes()
                    .map_err(|error| ExplorerError::Decode(error.to_string()))?;
                cleanup
                    .blob_deletes
                    .push((Ulid::generate().to_bytes().to_vec(), row));
            }
        }
    }
    Ok(cleanup)
}

#[cfg(test)]
mod tests {
    use super::super::migrate_output;
    use super::super::tests::{read, write};
    use aruna_core::keyspaces::{BLOB_CLEANUP_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE};
    use aruna_core::structs::storage::blob::{BackendLocation, BackendRef, BlobCleanupWork};
    use aruna_core::structs::storage::format::StoredFormat;
    use aruna_core::structs::storage::multipart::{
        MultipartPartKey, MultipartUpload, MultipartUploadStatus,
    };
    use aruna_core::user::id::UserId;
    use std::collections::HashMap;
    use std::time::SystemTime;
    use ulid::Ulid;

    // Rows that do not decode stay and are listed, and so do the parts of an unreadable upload;
    // only the part of an absent upload goes, with its blob queued.
    #[test]
    fn keeps_unreadable_uploads() {
        let (live, old, gone) = (Ulid::from(1), Ulid::from(2), Ulid::from(6));
        let upload = MultipartUpload {
            upload_id: live,
            backend: BackendRef::node_default(),
            storage_class: None,
            bucket: "bucket".to_string(),
            key: "object".to_string(),
            group_id: Ulid::from(3),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            status: MultipartUploadStatus::Open,
            checksum_hint: None,
            metadata: HashMap::new(),
            placement_policies: Vec::new(),
            subject_generation: 0,
            completing_since_ms: None,
            backend_upload: None,
            encryption: None,
        };
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(
            &path,
            UPLOAD_KEYSPACE,
            vec![
                (&live.to_bytes(), upload.to_bytes().expect("encodes")),
                (&old.to_bytes(), vec![1, 2, 3]),
            ],
        );
        let part_key = |upload_id, number| {
            MultipartPartKey::new(upload_id, number)
                .to_bytes()
                .expect("encodes")
        };
        let (live_part, old_part) = (part_key(live, 1), part_key(old, 1));
        let gone_part = part_key(gone, 1);
        let blob = |backend_path: &str| BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "parts".to_string(),
            backend_path: backend_path.to_string(),
            ulid: Ulid::from(5),
            format: StoredFormat::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: HashMap::new(),
        };
        // The layout before parts kept their provider ETag.
        let legacy = |location: BackendLocation| {
            postcard::to_allocvec(&(1u16, location, SystemTime::UNIX_EPOCH)).expect("encodes")
        };
        write(
            &path,
            UPLOAD_PART_KEYSPACE,
            vec![
                (&live_part, vec![4, 5]),
                (&old_part, legacy(blob("_parts/old/00001"))),
                (&gone_part, legacy(blob("_parts/gone/00001"))),
            ],
        );

        let output = migrate_output(database).expect("migration runs");

        let listed = |name: &str, key: &[u8]| {
            let note = format!("{name}/{}:", hex::encode(key));
            (output.unknown_rows.iter()).any(|row| row.starts_with(&note))
        };
        assert!(listed(UPLOAD_KEYSPACE, old.to_bytes().as_slice()));
        assert!(listed(UPLOAD_PART_KEYSPACE, live_part.as_slice()));
        assert_eq!(output.unknown_rows.len(), 2);
        assert_eq!(output.layout_after, output.layout_before);
        assert_eq!((output.uploads_scanned, output.uploads_deleted), (2, 0));
        assert_eq!(read(&path, UPLOAD_KEYSPACE).len(), 2);
        let parts = read(&path, UPLOAD_PART_KEYSPACE);
        assert_eq!((parts.len(), output.upload_parts_deleted), (2, 1));
        assert!(!parts.contains_key(&gone_part));
        // The absent upload's part blob is queued even if its reconcile row drained long ago.
        assert_eq!(output.upload_blobs_queued, 1);
        let queued: Vec<_> = read(&path, BLOB_CLEANUP_KEYSPACE)
            .into_values()
            .map(|value| BlobCleanupWork::from_bytes(&value).expect("row decodes"))
            .collect();
        let location = blob("_parts/gone/00001");
        assert_eq!(queued, [BlobCleanupWork::DeleteBlob { location }]);
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(
            (
                again.uploads_deleted,
                again.upload_parts_deleted,
                again.upload_blobs_queued
            ),
            (0, 0, 0)
        );
        assert_eq!(again.unknown_rows, output.unknown_rows);
    }
}
