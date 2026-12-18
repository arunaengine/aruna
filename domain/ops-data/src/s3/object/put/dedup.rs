//! Lets a linked re-upload with the bytes of the key's current version read that version's
//! file, and queues the release of the file the upload just wrote.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PutObjectError, PutObjectOperation, PutObjectState, Turn};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    BACKEND_VERSION_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, DELETE_CLAIM_KEYSPACE,
};
use aruna_core::rows::read_row;
use aruna_core::structs::storage::backend_import::{claim_key, version_key};
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobCleanupWork, BlobHeadKey, BlobLocationKey, BlobVersion,
    CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::types::{Key, Value};
use ulid::Ulid;

impl PutObjectOperation {
    /// Only Aruna's own linked write with a known backend version may give way: an import
    /// registers a file it did not write, and without the version no exact delete exists.
    fn dedups(&self) -> bool {
        self.import_rows.is_none()
            && !self.dedup_checked
            && self.seal_plan.is_none()
            && (self.plain.as_ref()).is_some_and(|plain| plain.version.is_some())
    }

    /// A sealed create-only table file never shares the head's location key, so a retry of the
    /// head's bytes looks up the head's own copy instead.
    fn sealed_table(&self) -> bool {
        self.table.is_some() && self.create_only && self.seal_plan.is_some()
    }

    /// Reads the key's current version in the version transaction, before the usual lookup.
    pub(super) fn read_current(&mut self) -> Option<Turn> {
        if !self.dedups() && (self.dedup_checked || !self.sealed_table()) {
            return None;
        }
        self.dedup_checked = true;
        let request = &self.config.request;
        let head = BlobHeadKey::new(request.bucket.clone(), request.key.clone()).to_bytes();
        let Ok(head) = head else {
            return Some(self.start_hash_lookup());
        };
        let read = read_row(BLOB_HEAD_KEYSPACE, head);
        Some(self.call(PutObjectState::ReadDedupHead, read))
    }

    /// Reads the version an import expects as the key's head, so a re-import of the file that
    /// version reads keeps its location instead of recording another copy of it.
    pub(super) fn read_expected(&mut self) -> Option<Turn> {
        let head = self
            .expected_head
            .flatten()
            .filter(|_| self.import_rows.is_some());
        let version_id = head.filter(|_| !self.dedup_checked)?;
        self.dedup_checked = true;
        let request = &self.config.request;
        let key = VersionKey::new(&request.bucket, &request.key, version_id).to_bytes();
        let Ok(key) = key else {
            return Some(self.start_hash_lookup());
        };
        let read = read_row(BLOB_VERSIONS_KEYSPACE, key);
        Some(self.call(PutObjectState::ReadDedupVersion, read))
    }

    pub(super) fn dedup_read(&mut self, value: Option<Value>) -> Turn {
        match (&self.state, value) {
            (PutObjectState::ReadDedupHead, Some(value)) => {
                let pointer = CurrentVersionPointer::from_bytes(&value)?;
                let request = &self.config.request;
                let key = VersionKey::new(&request.bucket, &request.key, pointer.version_id);
                let read = read_row(BLOB_VERSIONS_KEYSPACE, key.to_bytes()?);
                self.call(PutObjectState::ReadDedupVersion, read)
            }
            (PutObjectState::ReadDedupVersion, Some(value)) => {
                let version = BlobVersion::from_bytes(&value)?;
                let written = self.get_written_location();
                let same = written.is_some_and(|written| {
                    let hash = written.get_blake3();
                    version.blob_hash().map(|hash| &hash[..]) == hash
                        && version.blob_backend() == Some(&written.backend)
                });
                match version
                    .location_key()
                    .filter(|key| same && (plain_class(key) || self.sealed_table()))
                {
                    Some(key) => {
                        let read = read_row(BLOB_LOCATIONS_KEYSPACE, key.to_bytes());
                        self.call(PutObjectState::ReadDedupLocation, read)
                    }
                    None => self.start_hash_lookup(),
                }
            }
            (PutObjectState::ReadDedupLocation, Some(value)) => {
                let existing = BackendLocation::from_bytes(&value)?;
                let written = self.get_written_location().cloned();
                let written = written.ok_or(PutObjectError::MissingOutput)?;
                let usable = (existing.is_external() || self.sealed_table())
                    && !existing.staging
                    && !existing.partial
                    && existing.blob_size == written.blob_size;
                if usable && !self.publishing {
                    self.stored_copy = Some(existing.clone());
                    let stat = BlobEffect::StatCopy { location: existing };
                    return self.effect(PutObjectState::StatStoredCopy, Effect::blob(stat));
                }
                // A re-import may keep only the location of the file it reads, an upload only
                // a file the backend confirmed before publication.
                let import = self.import_rows.is_some();
                let confirmed = import || self.stored_copy.as_ref() == Some(&existing);
                if !usable || !confirmed || (import && !existing.same_object(&written)) {
                    return self.start_hash_lookup();
                }
                // A sealed table file retry reads the head's confirmed copy, which answers it.
                if self.sealed_table() {
                    self.output = Some(existing);
                    return self.read_object_lookup();
                }
                // The kept file's backend version decides a same-path reuse and its claim.
                let read = read_row(BACKEND_VERSION_KEYSPACE, version_key(existing.ulid));
                self.output = Some(existing);
                self.call(PutObjectState::ReadDedupProvider, read)
            }
            // A re-import keeps the location and releases nothing only at the provider version
            // the location is pinned to, also when neither names one.
            (PutObjectState::ReadDedupProvider, stored) if self.import_rows.is_some() => {
                let rows = self.import_rows.iter().flat_map(|rows| rows.writes.iter());
                let mut fresh = rows.filter(|(space, ..)| *space == BACKEND_VERSION_KEYSPACE);
                if stored.as_deref() == fresh.next().map(|(.., version)| &version[..]) {
                    return self.read_object_lookup();
                }
                self.output = None;
                self.start_hash_lookup()
            }
            (PutObjectState::ReadDedupProvider, value) => {
                let kept = self.get_output().cloned();
                let (Some(kept), Some(written)) = (kept, self.get_written_location().cloned())
                else {
                    return Err(PutObjectError::MissingOutput);
                };
                let fresh = self.plain.as_ref().and_then(|plain| plain.version.clone());
                let other = value.map(|value| String::from_utf8_lossy(&value).into_owned());
                // At the same path only another backend version of it is another file.
                let other_bytes = other.is_some() && other != fresh;
                if kept.same_object(&written) && !other_bytes {
                    self.output = None;
                    return self.start_hash_lookup();
                }
                let Some(other) = other else {
                    return self.reuse(written, kept);
                };
                // A version a release is deleting takes no new reader.
                let read = read_row(DELETE_CLAIM_KEYSPACE, claim_key(&kept, &other)?);
                self.call(PutObjectState::ReadDedupClaim, read)
            }
            (PutObjectState::ReadDedupClaim, None) => {
                let kept = self.get_output().cloned();
                let (Some(kept), Some(written)) = (kept, self.get_written_location().cloned())
                else {
                    return Err(PutObjectError::MissingOutput);
                };
                self.reuse(written, kept)
            }
            (PutObjectState::ReadDedupClaim, Some(_)) => {
                self.output = None;
                self.start_hash_lookup()
            }
            _ => self.start_hash_lookup(),
        }
    }

    fn reuse(&mut self, written: BackendLocation, existing: BackendLocation) -> Turn {
        self.dedup = Some(written);
        self.output = Some(existing);
        self.read_object_lookup()
    }

    /// The release of the written file, committed with the version that reads the older one.
    pub(super) fn dedup_release(
        &self,
        key: Ulid,
    ) -> Option<Result<(&'static str, Key, Value), ConversionError>> {
        let written = self.dedup.as_ref()?;
        let plain = self.plain.as_ref()?;
        let work = BlobCleanupWork::ReleaseRenamed {
            location: written.clone(),
            import_id: plain.target.import_id,
            version_id: self.version_id?,
            version: plain.version.clone()?,
        };
        let key = key.to_bytes().to_vec().into();
        Some(work.to_bytes().map(|value| {
            let space = BLOB_CLEANUP_KEYSPACE;
            (space, key, value.into())
        }))
    }
}

/// A linked file has its own location row; only such a row is shared this way.
fn plain_class(key: &BlobLocationKey) -> bool {
    matches!(key.encoding, EncodingClass::Plain { .. })
}
