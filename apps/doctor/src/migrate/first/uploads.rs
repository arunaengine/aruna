//! Deletes stale multipart rows and queues the stored blobs of their parts for deletion; rows it
//! cannot read stay and are listed as unknown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::families::exact;
use super::row_note;
use super::session_refs::{self, Layout};
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::{UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE};
use aruna_core::structs::storage::blob::BlobCleanupWork;
use aruna_core::structs::storage::multipart::{MultipartPart, MultipartPartKey, MultipartUpload};
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use std::collections::BTreeSet;
use ulid::Ulid;

/// Upload records before the seal plan of encrypted uploads, the provider upload, the completion
/// lease, the subject generation and the placement policies.
const UPLOAD_LAYOUTS: [Layout; 5] = [
    &[("MultipartUpload", 15)],
    &[("MultipartUpload", 14)],
    &[("MultipartUpload", 13)],
    &[("MultipartUpload", 12)],
    &[("MultipartUpload", 11)],
];
/// Part records before the sealed piece, and before the provider ETag.
const PART_LAYOUTS: [Layout; 2] = [&[("MultipartPart", 4)], &[("MultipartPart", 3)]];

/// Upload and part rows to remove, and a delete row per stored part blob: the reconcile rows
/// that once named those blobs may have drained already.
pub(super) struct UploadCleanup {
    pub(super) scanned: usize,
    pub(super) uploads: Vec<Vec<u8>>,
    pub(super) parts: Vec<Vec<u8>>,
    pub(super) blob_deletes: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A part in the current or an older layout, and whether it is the current one. Every byte must
/// be used, and older layouts count only on an unnumbered database, where they can exist.
fn known_part(value: &[u8], unnumbered: bool) -> Option<(bool, MultipartPart)> {
    if let Some(part) = exact::<MultipartPart>(value) {
        return Some((true, part));
    }
    let older = PART_LAYOUTS
        .into_iter()
        .filter(|_| unnumbered)
        .find_map(|layout| session_refs::decode::<MultipartPart>(value, layout).ok());
    older.map(|part| (false, part))
}

/// Whether `value` is an upload record of an older layout, which is stale.
fn older_upload(value: &[u8]) -> bool {
    let decodes = |layout| session_refs::decode::<MultipartUpload>(value, layout).is_ok();
    UPLOAD_LAYOUTS.into_iter().any(decodes)
}

/// An upload or part row of no known layout goes to `unknown` and stays, and so do the parts of
/// such an upload; no blob of either is queued. A numbered database holds current rows only, so
/// there a row that reads as an older layout is a torn one and stays too.
pub(super) fn stale_uploads(
    db: &OptimisticTxDatabase,
    uploads: &OptimisticTxKeyspace,
    parts: &OptimisticTxKeyspace,
    unnumbered: bool,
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
            Err(_) if unnumbered && older_upload(&value) => cleanup.uploads.push(key.to_vec()),
            Err(error) => {
                unknown.push(row_note(UPLOAD_KEYSPACE, &key, error));
                unread.insert(key.to_vec());
            }
        }
    }
    for entry in read.iter(parts) {
        let (key, value) = entry.into_inner()?;
        let known = exact::<MultipartPartKey>(&key).zip(known_part(&value, unnumbered));
        let Some((part_key, (current, part))) = known else {
            unknown.push(row_note(UPLOAD_PART_KEYSPACE, &key, "no known layout"));
            continue;
        };
        let owned = current && live.contains(&part_key.upload_id);
        if !owned && !unread.contains(part_key.upload_id.to_bytes().as_slice()) {
            cleanup.parts.push(key.to_vec());
            // An in-place part has no blob of its own: its provider upload held the bytes.
            if !part.location.partial {
                let location = part.location;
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
    use super::super::tests::{node_state, read, write};
    use aruna_core::keyspaces::{
        BLOB_CLEANUP_KEYSPACE, NODE_STATE_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE,
    };
    use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
    use aruna_core::structs::storage::blob::{BackendLocation, BackendRef, BlobCleanupWork};
    use aruna_core::structs::storage::format::StoredFormat;
    use aruna_core::structs::storage::multipart::{
        MultipartPart, MultipartPartKey, MultipartUpload, MultipartUploadStatus,
    };
    use aruna_core::user::id::UserId;
    use std::collections::HashMap;
    use std::path::Path;
    use std::time::SystemTime;
    use ulid::Ulid;

    // Rows of no known layout stay and are listed, and so do the parts of an unreadable upload;
    // only the part of an absent upload goes, with its blob queued.
    #[test]
    fn keeps_unreadable_uploads() {
        let (live, old, gone) = (Ulid::from(1), Ulid::from(2), Ulid::from(6));
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(
            &path,
            UPLOAD_KEYSPACE,
            vec![
                (&live.to_bytes(), upload(live).to_bytes().expect("encodes")),
                (&old.to_bytes(), vec![1, 2, 3]),
            ],
        );
        let (live_part, old_part) = (part_key(live, 1), part_key(old, 1));
        let (torn_part, gone_part) = (part_key(live, 2), part_key(gone, 1));
        // A bad tag where the provider ETag starts, which a decoder that skips bytes would miss.
        let mut torn = legacy(blob("_parts/live/00002"));
        torn.push(5);
        write(
            &path,
            UPLOAD_PART_KEYSPACE,
            vec![
                (&live_part, vec![4, 5]),
                (&torn_part, torn),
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
        assert!(listed(UPLOAD_PART_KEYSPACE, torn_part.as_slice()));
        assert_eq!(output.unknown_rows.len(), 3);
        assert_eq!(output.layout_after, output.layout_before);
        assert_eq!((output.uploads_scanned, output.uploads_deleted), (2, 0));
        assert_eq!(read(&path, UPLOAD_KEYSPACE).len(), 2);
        let parts = read(&path, UPLOAD_PART_KEYSPACE);
        assert_eq!((parts.len(), output.upload_parts_deleted), (3, 1));
        assert!(!parts.contains_key(&gone_part));
        // The absent upload's part blob is queued even if its reconcile row drained long ago.
        assert_eq!(output.upload_blobs_queued, 1);
        let location = blob("_parts/gone/00001");
        assert_eq!(queued(&path), [BlobCleanupWork::DeleteBlob { location }]);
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

    // A numbered database holds current rows only: an upload that lost its last byte reads as an
    // older layout, but it is a torn row, so it is listed and stays.
    #[test]
    fn numbered_keeps_torn() {
        let torn = Ulid::from(3);
        let mut row = upload(torn).to_bytes().expect("encodes");
        row.truncate(row.len() - 1);
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        node_state(&path);
        let number = encode_layout(2).to_vec();
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, number)]);
        write(&path, UPLOAD_KEYSPACE, vec![(&torn.to_bytes(), row)]);

        let output = migrate_output(path.to_str().expect("path")).expect("migration runs");

        assert_eq!(output.unknown_rows.len(), 1, "{:?}", output.unknown_rows);
        assert_eq!((output.uploads_deleted, output.layout_after), (0, Some(2)));
        assert_eq!(read(&path, UPLOAD_KEYSPACE).len(), 1);
    }

    // Uploads and parts of older known layouts are stale: they go with the blobs of the parts,
    // and the run takes the new layout number.
    #[test]
    fn deletes_older_uploads() {
        let (before_seal, before_provider) = (Ulid::from(7), Ulid::from(8));
        let before_policy = Ulid::from(9);
        // Each field a layout lacks is a trailing none, zero or empty value here, one zero byte.
        let older = |mut bytes: Vec<u8>, lacking: usize| {
            bytes.truncate(bytes.len() - lacking);
            bytes
        };
        let encoded = |upload_id| upload(upload_id).to_bytes().expect("encodes");
        let seal_row = older(encoded(before_seal), 1);
        let provider_row = older(encoded(before_provider), 2);
        let policy_row = older(encoded(before_policy), 5);
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        write(
            &path,
            UPLOAD_KEYSPACE,
            vec![
                (&before_seal.to_bytes(), seal_row),
                (&before_provider.to_bytes(), provider_row),
                (&before_policy.to_bytes(), policy_row),
            ],
        );
        let part = MultipartPart {
            part_number: 1,
            location: blob("_parts/seal/00001"),
            created_at: SystemTime::UNIX_EPOCH,
            backend_etag: Some("etag".to_string()),
            piece: None,
        };
        let etag_part = older(part.to_bytes().expect("encodes"), 1);
        let old_part = legacy(blob("_parts/old/00001"));
        write(
            &path,
            UPLOAD_PART_KEYSPACE,
            vec![
                (&part_key(before_seal, 1), etag_part),
                (&part_key(before_provider, 1), old_part),
            ],
        );

        let output = migrate_output(path.to_str().expect("path")).expect("migration runs");

        assert!(output.unknown_rows.is_empty(), "{:?}", output.unknown_rows);
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
        assert_eq!(
            (output.uploads_deleted, output.upload_parts_deleted),
            (3, 2)
        );
        assert!(read(&path, UPLOAD_KEYSPACE).is_empty());
        assert!(read(&path, UPLOAD_PART_KEYSPACE).is_empty());
        // The part before the sealed piece kept its provider ETag and still names its blob.
        let (blobs, location) = (queued(&path), part.location);
        assert!(blobs.contains(&BlobCleanupWork::DeleteBlob { location }));
        assert_eq!(blobs.len(), 2);
    }

    fn upload(upload_id: Ulid) -> MultipartUpload {
        MultipartUpload {
            upload_id,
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
        }
    }

    fn part_key(upload_id: Ulid, number: u16) -> Vec<u8> {
        let key = MultipartPartKey::new(upload_id, number);
        key.to_bytes().expect("encodes")
    }

    fn blob(backend_path: &str) -> BackendLocation {
        BackendLocation {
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
        }
    }

    /// A part as stored before parts kept their provider ETag.
    fn legacy(location: BackendLocation) -> Vec<u8> {
        postcard::to_allocvec(&(1u16, location, SystemTime::UNIX_EPOCH)).expect("encodes")
    }

    fn queued(path: &Path) -> Vec<BlobCleanupWork> {
        let rows = read(path, BLOB_CLEANUP_KEYSPACE).into_values();
        let decode = |value: Vec<u8>| BlobCleanupWork::from_bytes(&value).expect("row decodes");
        rows.map(decode).collect()
    }
}
