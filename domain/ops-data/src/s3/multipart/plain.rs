//! Composes a completed upload at its path in the tenant's folders under a backend import rule.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{CompleteUploadError, CompleteUploadOperation, CompleteUploadState, Turn};
use crate::s3::object::put::fenced::{Fenced, FencedWrite};
use crate::s3::object::put::plain::{
    PlainRecord, intent_keys, intent_rows, owner_call, path_owned, same_name_path, version_row,
};
use crate::s3::object::put::trail::{Trail, TrailScan, trail_ranges};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BUCKET_CREATION_KEYSPACE, DELETE_TRAIL_KEYSPACE, IMPORT_INTENT_KEYSPACE,
    IMPORTED_OBJECT_KEYSPACE,
};
use aruna_core::rows::read_row;
use aruna_core::structs::storage::backend_import::PlainPath;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobVersion, ResolvedBackend, VersionKey,
};
use aruna_core::structs::storage::delete_audit::BlobAuditRecord;
use aruna_core::structs::storage::distribution::hint::mint_version;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::routing::{PlainTarget, RoutingSnapshot};
use aruna_core::types::{Key, Value};
use ulid::Ulid;

/// Trail entries one read of the finalize transaction returns.
const TRAIL_PAGE: usize = 500;
use aruna_core::structs::storage::backend_import::{
    WriteIntent, WritePrecondition, import_key, intent_key, object_key, tagged_path,
};
use aruna_core::structs::storage::multipart::BackendUpload;

/// Intent rows of one write, keyspace, key and stored value.
type IntentRows = Vec<(String, Key, Value)>;

impl CompleteUploadOperation {
    /// Routing inputs that may name a plain path for the completed object.
    pub fn with_routing(mut self, routing: RoutingSnapshot) -> Self {
        self.routing = Some(routing);
        self
    }

    /// A plain path only for raw parts composed on the rule's write backend. A same-name
    /// object first looks at the path; no lock is held.
    pub(super) fn plain_compose(&mut self) -> Option<Turn> {
        if let Some(location) = self.plain_upload().map(|upload| upload.location.clone()) {
            return Some(self.stat_in_place(location));
        }
        let upload = self.upload_record.as_ref()?;
        if self.compression != Compression::Off || upload.backend_upload.is_some() {
            return None;
        }
        let id = self
            .version_id
            .unwrap_or_else(|| mint_version(self.ids.mint(self.now_ms), self.set_hint));
        let (bucket, key) = (&self.input.bucket, &self.input.key);
        let target = self
            .routing
            .as_ref()?
            .plain_target(bucket, key, id)
            .filter(|target| target.backend == upload.backend)?;
        self.version_id = Some(id);
        let stat_at = (target.backend.clone(), target.path.clone());
        let (same_name, path) = (target.same_name, target.path.clone());
        self.plain = Some(target);
        if !same_name {
            return Some(self.compose_plain(path, false));
        }
        Some(self.read_owner(stat_at))
    }

    /// The rule's record of the path decides first whether the file there may be replaced.
    /// The record is read at the path the object completes at. Without the rule nothing proves
    /// an owner, so the file there is kept.
    fn read_owner(&mut self, stat_at: (BackendRef, String)) -> Turn {
        let at = self.plain.clone().map(|target| PlainTarget {
            path: stat_at.1.clone(),
            ..target
        });
        self.plain_stat_at = Some(stat_at);
        match at.as_ref().and_then(owner_call) {
            Some(read) => self.call(CompleteUploadState::ReadPlainOwner, read),
            None => {
                // The rules may have changed since the upload began, so nothing proves an owner.
                self.plain_owned = false;
                self.stat_plain()
            }
        }
    }

    pub(super) fn plain_owner(&mut self, value: Option<Value>) -> Turn {
        self.plain_owned = path_owned(value.as_deref(), &self.input.key)?;
        self.stat_plain()
    }

    fn stat_plain(&mut self) -> Turn {
        let stat_at = self.plain_stat_at.clone();
        let (backend, path) = stat_at.ok_or(CompleteUploadError::InvalidOperationState)?;
        let stat = BlobEffect::StatPlain { backend, path };
        self.effect(CompleteUploadState::StatPlain, Effect::blob(stat))
    }

    /// The provider upload of an upload that opened at its plain path.
    pub(super) fn plain_upload(&self) -> Option<&BackendUpload> {
        let upload = self.upload_record.as_ref()?.backend_upload.as_ref()?;
        upload.location.is_external().then_some(upload)
    }

    /// The object completes where its parts streamed to; the version id is the one the path
    /// was chosen with, also after a pattern change. The provider completes in place, so the
    /// path is looked at again.
    fn stat_in_place(&mut self, location: BackendLocation) -> Turn {
        let id = location.ulid;
        let (bucket, key, path) = (&self.input.bucket, &self.input.key, &location.backend_path);
        self.plain = self
            .routing
            .as_ref()
            .and_then(|routing| routing.saved_target(bucket, key, &location.backend, path));
        self.version_id = Some(id);
        self.read_owner((location.backend, location.backend_path))
    }

    pub(super) fn plain_stat(&mut self, event: Event) -> Turn {
        let (exists, version) = match event.into_blob() {
            Ok(BlobEvent::PlainStat { exists, version }) => (exists, version),
            Ok(BlobEvent::Error(error)) => return Err(error.into()),
            _ => return Err(CompleteUploadError::InvalidOperationState),
        };
        // Only a backend with versions keeps a file that appeared meanwhile; else it conflicts.
        if self.plain_upload().is_some() {
            let replaces = exists && version.is_some() && self.plain_owned;
            let path = (self.plain_upload()).map(|upload| upload.location.backend_path.clone());
            return match (self.complete_provider(!replaces), path) {
                // A provider upload completes at its own path only.
                (Some(call), Some(path)) => self.intent_first(&path, false, call),
                _ => Err(CompleteUploadError::InvalidOperationState),
            };
        }
        let (Some(target), Some(id)) = (self.plain.as_ref(), self.version_id) else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        let (path, replaces) = (&target.path, version.is_some() && self.plain_owned);
        let (path, if_not_exists) = same_name_path(path, id, exists, replaces);
        self.compose_plain(path, if_not_exists)
    }

    /// Another writer took the free path first; the parts are still there, so the object
    /// takes its tagged path instead.
    pub(super) fn plain_taken(&mut self) -> Turn {
        // The refused compose moved no byte, so its intents must not claim the path.
        if !self.written_intent.is_empty() {
            let space = IMPORT_INTENT_KEYSPACE.to_string();
            let deletes = (self.written_intent.iter()).map(|key| (space.clone(), key.clone()));
            let call = IoCall::Delete(deletes.collect());
            return self.call(CompleteUploadState::DropIntent, call);
        }
        // Parts in a provider upload cannot move to another path; the client uploads again.
        if self.plain_upload().is_some() {
            return Err(BlobError::PathTaken.into());
        }
        let (Some(target), Some(id)) = (self.plain.as_ref(), self.version_id) else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        let tagged = tagged_path(&target.path, id);
        if (self.plain_path.as_ref()).is_some_and(|plain| plain.path == tagged) {
            return Err(BlobError::PathTaken.into());
        }
        self.compose_plain(tagged, true)
    }

    fn compose_plain(&mut self, path: String, if_not_exists: bool) -> Turn {
        let (Some(upload), Some(ulid)) = (self.upload_record.as_ref(), self.version_id) else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        let resolved = ResolvedBackend::new(upload.backend.clone(), upload.storage_class.clone());
        let plain = PlainPath {
            path,
            ulid,
            version_id: ulid,
            if_not_exists,
            exact: false,
        };
        self.plain_path = Some(plain.clone());
        let path = plain.path.clone();
        let compose = BlobEffect::Compose {
            bucket: self.input.bucket.clone(),
            key: self.input.key.clone(),
            resolved,
            created_by: self.input.created_by,
            parts: (self.resolved_parts.iter())
                .map(|part| part.location.clone())
                .collect(),
            plain: Some(plain),
        };
        self.intent_first(&path, if_not_exists, Effect::blob(compose).into())
    }

    /// A listed plain object stores its identity before `compose` moves any byte to `path`.
    fn intent_first(&mut self, path: &str, if_not_exists: bool, compose: IoCall) -> Turn {
        let (Some(target), Some(version_id)) = (self.plain.as_ref(), self.version_id) else {
            return self.compose(compose);
        };
        if !target.listed {
            return self.compose(compose);
        }
        let intent = WriteIntent {
            key: self.input.key.clone(),
            version_id,
            backend: target.backend.clone(),
            created_by: self.input.created_by,
            written: None,
            mover: None,
            condition: self.write_condition(),
            refused: false,
        };
        let keys = intent_keys(target.import_id, path, version_id, if_not_exists);
        let rule = self.rule_key();
        let rule = rule.ok_or(CompleteUploadError::InvalidOperationState)?;
        let rows = intent_rows(&keys, &intent)?;
        self.written_intent = keys;
        self.pending_compose = Some(compose);
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        self.call(CompleteUploadState::WriteIntent, fence)
    }

    /// The destination preconditions that import recovery must also enforce.
    fn write_condition(&self) -> WritePrecondition {
        WritePrecondition {
            create_only: self.create_only,
            if_match: self.if_match.clone(),
        }
    }

    /// The intent of a refused completion, which recovery never registers.
    pub(super) fn refused_intent(&self) -> Option<WriteIntent> {
        let target = self
            .plain
            .as_ref()
            .filter(|_| !self.written_intent.is_empty())?;
        let written = (self.composed_location.as_ref()).and_then(|location| location.get_blake3());
        Some(WriteIntent {
            key: self.input.key.clone(),
            version_id: self.version_id?,
            backend: target.backend.clone(),
            created_by: self.input.created_by,
            written: written.and_then(|hash| hash.try_into().ok()),
            mover: None,
            condition: self.write_condition(),
            refused: true,
        })
    }

    /// Marks the intents of a refused completion refused on disk before the
    /// refusal answers, as a refused plain write does; `None` when it recorded none.
    pub(super) fn mark_refused_intent(&mut self) -> Option<Turn> {
        let rule = self.rule_key()?;
        let rows = match self.refused_rows()? {
            Ok(rows) => rows,
            Err(error) => return Some(Err(error.into())),
        };
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        Some(self.call(CompleteUploadState::MarkRefusedIntent, fence))
    }

    /// The refused intent rows of every path the completion claimed. Only the path the bytes
    /// reached keeps their hash, so another file at an unused path stays its own.
    pub(super) fn refused_rows(&self) -> Option<Result<IntentRows, ConversionError>> {
        let intent = self.refused_intent()?;
        let target = self.plain.as_ref()?;
        let composed = (self.composed_location.as_ref())
            .map(|written| intent_key(target.import_id, &written.backend_path, intent.version_id));
        let mut keys = self.written_intent.clone();
        if let Some(key) = composed.as_ref().filter(|key| !keys.contains(key)) {
            keys.push(key.clone());
        }
        let unproven = WriteIntent {
            written: None,
            ..intent.clone()
        };
        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            let row = match Some(&key) == composed.as_ref() {
                true => &intent,
                false => &unproven,
            };
            match intent_rows(&[key], row) {
                Ok(mut written) => rows.append(&mut written),
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(rows))
    }

    /// The refused intent is synced before the refusal; a removed rule leaves nothing to mark.
    pub(super) fn refused_intent_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written) => self.call(CompleteUploadState::SyncRefusedIntent, IoCall::Sync),
            Ok(Fenced::RuleGone) => {
                self.state = CompleteUploadState::Error;
                Err(self
                    .refusal
                    .take()
                    .unwrap_or(CompleteUploadError::InvalidOperationState))
            }
            Err(error) => {
                self.state = CompleteUploadState::Error;
                Err(error.into())
            }
        }
    }

    /// The key of the import rule of a listed object.
    fn rule_key(&self) -> Option<Key> {
        let target = self.plain.as_ref().filter(|target| target.listed)?;
        let group_id = self.upload_record.as_ref()?.group_id;
        Some(import_key(group_id, target.import_id))
    }

    /// The refused compose goes on only once its intents are gone for good; a failed delete or
    /// sync keeps them and fails the upload with that error.
    pub(super) fn intent_dropped(&mut self, result: IoResult) -> Turn {
        result.done()?;
        self.call(CompleteUploadState::SyncDroppedIntent, IoCall::Sync)
    }

    pub(super) fn dropped_synced(&mut self, result: IoResult) -> Turn {
        result.done()?;
        self.written_intent.clear();
        self.plain_taken()
    }

    /// Records the hash of the composed bytes in the intent of the path they reached. A lost
    /// record leaves the intent unproven, which an import reports instead of trusting.
    pub(super) fn write_evidence(&mut self) -> Option<Turn> {
        let target = self
            .plain
            .as_ref()
            .filter(|_| !self.written_intent.is_empty())?;
        let written = self.composed_location.as_ref()?;
        let intent = WriteIntent {
            key: self.input.key.clone(),
            version_id: self.version_id?,
            backend: target.backend.clone(),
            created_by: self.input.created_by,
            written: Some(written.get_blake3()?.try_into().ok()?),
            mover: None,
            condition: self.write_condition(),
            refused: false,
        };
        let path = &written.backend_path;
        let key = intent_key(target.import_id, path, intent.version_id);
        let (rows, rule) = (intent_rows(&[key], &intent), self.rule_key()?);
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => return Some(Err(error.into())),
        };
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        Some(self.call(CompleteUploadState::WriteEvidence, fence))
    }

    /// The hash is stored with a read of the rule; a removed rule gets none, and the upload
    /// goes on as one without its rule.
    pub(super) fn evidence_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written | Fenced::RuleGone) => self.start_finalize(),
            Err(error) => Err(error.into()),
        }
    }

    /// The compose waits until its intent is stored with a read of the rule and synced to
    /// disk; a removed rule stores nothing and fails the upload.
    pub(super) fn intent_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written) => self.call(CompleteUploadState::SyncIntent, IoCall::Sync),
            Ok(Fenced::RuleGone) => {
                self.written_intent.clear();
                Err(CompleteUploadError::ImportRemoved)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn intent_synced(&mut self, result: IoResult) -> Turn {
        result.done()?;
        let compose = self.pending_compose.take();
        let compose = compose.ok_or(CompleteUploadError::InvalidOperationState)?;
        self.compose(compose)
    }

    /// The committed version holds the identity its intent recorded, so the intent goes.
    pub(super) fn retire_intent(&mut self) -> Option<Turn> {
        if self.written_intent.is_empty() {
            return None;
        }
        let space = IMPORT_INTENT_KEYSPACE.to_string();
        let deletes = (self.written_intent.iter()).map(|key| (space.clone(), key.clone()));
        let call = IoCall::Delete(deletes.collect());
        Some(self.call(CompleteUploadState::RetireIntent, call))
    }

    /// Reads the version in the finalize transaction, so a registration meanwhile conflicts.
    pub(super) fn read_registered(&mut self, version_id: Ulid) -> Turn {
        let key = VersionKey::new(&self.input.bucket, &self.input.key, version_id).to_bytes()?;
        let read = read_row(BLOB_VERSIONS_KEYSPACE, key);
        self.call(CompleteUploadState::ReadRegistered, read)
    }

    /// The same bytes an import registered finish the upload without a second head move or
    /// charge; other content under the version id is a conflict.
    pub(super) fn registered_read(&mut self, value: Option<Value>) -> Turn {
        let Some(value) = value else {
            if let Some(error) = self.refusal.take() {
                return Err(error);
            }
            self.registered = false;
            return self.writer_trail();
        };
        let stored = BlobVersion::from_bytes(value.as_ref()).ok();
        let hash = stored.as_ref().and_then(|version| version.blob_hash());
        let written = (self.final_location.as_ref()).and_then(|location| location.get_blake3());
        if hash.is_none() || hash.map(|hash| &hash[..]) != written {
            return Err(CompleteUploadError::VersionExists);
        }
        self.registered = true;
        // The import's own location reads the file, so a second one would count it twice.
        let staged = self.final_location.as_ref().filter(|_| self.new_blob);
        let Some(key) = staged.and_then(|location| location.location_key().ok()) else {
            return self.delete_upload_records();
        };
        self.new_blob = false;
        let row = (BLOB_LOCATIONS_KEYSPACE.to_string(), key.to_bytes().into());
        self.call(
            CompleteUploadState::DropStagedLocation,
            IoCall::Delete(vec![row]),
        )
    }

    /// An upload whose version an import registered and a user then deleted or purged must not
    /// publish it again, so its unregistered version reads the trail before the head moves.
    fn writer_trail(&mut self) -> Turn {
        let (Some(version_id), Some(record)) = (self.version_id, self.upload_record.as_ref())
        else {
            return Err(CompleteUploadError::CompleteUploadFailed);
        };
        let group_id = record.group_id;
        let scan = self
            .trail_scan
            .get_or_insert_with(|| TrailScan::new(version_id));
        scan.writer = true;
        let Some(incarnation) = scan.incarnation else {
            let bucket = self.input.bucket.as_bytes().to_vec();
            let read = read_row(BUCKET_CREATION_KEYSPACE, bucket);
            return self.call(CompleteUploadState::ReadTrail, read);
        };
        let bucket = (self.input.bucket.as_str(), incarnation);
        let ranges = trail_ranges(group_id, bucket, &self.input.key);
        let Some(prefix) = ranges.get(scan.range).cloned() else {
            let existing = self.existing_pointer.clone();
            return self.write_head(existing.as_ref(), version_id);
        };
        let page = IoCall::Page {
            space: DELETE_TRAIL_KEYSPACE.to_string(),
            after: scan.after(&prefix),
            prefix,
            limit: TRAIL_PAGE,
        };
        self.call(CompleteUploadState::ReadTrail, page)
    }

    pub(super) fn trail_read(&mut self, result: IoResult) -> Turn {
        let (bucket, key) = (&self.input.bucket, &self.input.key);
        let scan = self.trail_scan.as_mut();
        let scan = scan.ok_or(CompleteUploadError::InvalidOperationState)?;
        if scan.incarnation.is_none() {
            scan.set_creation(result.value()?.as_deref());
            return self.writer_trail();
        }
        let (values, next) = result.page()?;
        for (_, value) in values {
            let record = BlobAuditRecord::from_bytes(&value)?;
            scan.trail = scan.trail.add(&record, bucket, key, scan.version_id);
        }
        scan.range += usize::from(next.is_none());
        scan.after = next;
        if scan.trail == Trail::Removed {
            return Err(CompleteUploadError::HistoryDeleted);
        }
        self.writer_trail()
    }

    /// Reads the rule of a listed plain object in the finalize transaction, so its import
    /// row is written only while the rule exists.
    pub(super) fn plain_fence(&mut self) -> Option<Turn> {
        let target = self.plain.as_ref().filter(|target| target.listed)?;
        let group_id = self.upload_record.as_ref()?.group_id;
        // Which other rules read the composed path is read in this transaction first.
        if !self.readers.done() {
            let page = self.readers.page_call(group_id);
            return Some(self.call(CompleteUploadState::ReadReaders, page));
        }
        let rule = (
            BACKEND_IMPORT_KEYSPACE.to_string(),
            import_key(group_id, target.import_id),
        );
        let reads = std::iter::once(rule).chain(self.shared_rows()).collect();
        Some(self.call(CompleteUploadState::ReadImportRule, IoCall::Read(reads)))
    }

    pub(super) fn readers_read(&mut self, result: IoResult) -> Turn {
        let path = (self.composed_location.as_ref()).map(|written| written.backend_path.clone());
        let group_id = self.upload_record.as_ref().map(|record| record.group_id);
        let (Some(target), Some(path), Some(group_id)) = (self.plain.as_mut(), path, group_id)
        else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        let reading = (target.import_id, &target.backend, path.as_str());
        let read = self.readers.read_page(result.page()?, reading);
        match read.map_err(|_| CompleteUploadError::InvalidOperationState)? {
            Some(readers) => {
                target.shared = readers;
                let fence = self.plain_fence();
                fence.unwrap_or(Err(CompleteUploadError::InvalidOperationState))
            }
            None => {
                let page = self.readers.page_call(group_id);
                Ok(Next::Call(page))
            }
        }
    }

    /// The records other rules sharing the folder would keep of the composed path.
    fn shared_rows(&self) -> Vec<(String, Key)> {
        let (Some(target), Some(written)) = (self.plain.as_ref(), self.composed_location.as_ref())
        else {
            return Vec::new();
        };
        let path = &written.backend_path;
        let rows = target
            .shared
            .iter()
            .map(|import_id| object_key(*import_id, path));
        rows.map(|key| (IMPORTED_OBJECT_KEYSPACE.to_string(), key))
            .collect()
    }

    /// The rule must exist, and no other rule sharing the folder may hold the path.
    pub(super) fn import_rule_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let Some((rule, others)) = values.split_first() else {
            return Err(CompleteUploadError::InvalidOperationState);
        };
        if others.len() != self.shared_rows().len() {
            return Err(CompleteUploadError::InvalidOperationState);
        }
        if others.iter().any(Option::is_some) {
            return Err(BlobError::PathTaken.into());
        }
        self.write_cleanup_records(rule.is_some())
    }

    /// The backend version and import row of a plain object, written with its version.
    pub(super) fn plain_records(
        &self,
        rule_exists: bool,
        release: Ulid,
    ) -> Result<Vec<(String, Key, Value)>, aruna_core::errors::ConversionError> {
        let (Some(written), Some(output), Some(version_id)) = (
            self.composed_location.as_ref(),
            self.final_location.as_ref(),
            self.version_id,
        ) else {
            return Ok(Vec::new());
        };
        // A deduplicated version reads the older location, so it needs no version row.
        let version = self.plain_version.as_deref();
        let version = version.filter(|_| output.ulid == written.ulid);
        // An object completed in place after its rule was removed still keeps its version.
        let Some(target) = self.plain.as_ref() else {
            let row = version.map(|version| version_row(written, version));
            return Ok(row.into_iter().collect());
        };
        let record = PlainRecord {
            target,
            written,
            version,
            etag: self.plain_etag.as_deref(),
            version_id,
            key: &self.input.key,
        };
        let mut writes = record.writes(rule_exists)?;
        writes.extend(self.dedup_release(release).transpose()?);
        Ok(writes)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{CompleteUploadInput, CompleteUploadResult};
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::keyspaces::{
        BACKEND_VERSION_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE,
    };
    use aruna_core::operation::Operation;
    use aruna_core::structs::checksum::HASH_BLAKE3;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::backend_import::{
        BackendImport, DEFAULT_PATTERN, ImportedObject, ObjectIfMatch,
    };
    use aruna_core::structs::storage::blob::{BlobCleanupWork, CurrentVersionPointer};

    use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};
    use aruna_core::structs::storage::multipart::{
        MultipartChecksumType, MultipartUpload, MultipartUploadStatus,
    };
    use aruna_core::structs::storage::routing::{BackendCatalog, GroupRoutingInputs};
    use aruna_core::user::id::UserId;
    use std::collections::{BTreeSet, HashMap};
    use std::time::SystemTime;

    fn backend_id() -> Ulid {
        Ulid::from_bytes([5u8; 16])
    }

    fn operation(pattern: &str) -> CompleteUploadOperation {
        let realm_id = RealmId::from_bytes([3u8; 32]);
        let input = CompleteUploadInput {
            bucket: "bucket".to_string(),
            key: "in/object".to_string(),
            upload_id: Ulid::from_parts(1, 1),
            realm_id,
            node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
            completed_parts: vec![],
            expected_checksums: vec![],
            checksum_algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
            checksum_type_explicit: false,
            object_size: None,
            created_by: UserId::local(Ulid::from_parts(2, 2), realm_id),
            quota_ceiling: None,
            now_ms: 0,
        };
        let record = MultipartUpload {
            upload_id: input.upload_id,
            backend: BackendRef::Group(backend_id()),
            storage_class: None,
            bucket: input.bucket.clone(),
            key: input.key.clone(),
            group_id: Ulid::from_parts(3, 3),
            created_by: input.created_by,
            created_at: SystemTime::UNIX_EPOCH,
            status: MultipartUploadStatus::Completing,
            checksum_hint: None,
            metadata: HashMap::new(),
            placement_policies: Vec::new(),
            subject_generation: 0,
            completing_since_ms: None,
            backend_upload: None,
            encryption: None,
        };
        let catalog = BackendCatalog::new("default").with_backend("default", None);
        let routing = RoutingSnapshot::new(Ulid::from_parts(3, 3), catalog).with_group_inputs(
            GroupRoutingInputs {
                backend_ids: BTreeSet::from([backend_id()]),
                imports: vec![rule(Ulid::from_bytes([4u8; 16]), "bucket", "in/", pattern)],
                ..Default::default()
            },
        );
        let mut operation = CompleteUploadOperation::new(input).with_routing(routing);
        operation.upload_record = Some(record);
        operation
    }

    fn rule(import_id: Ulid, bucket: &str, key_prefix: &str, pattern: &str) -> BackendImport {
        BackendImport {
            import_id,
            group_id: Ulid::from_parts(3, 3),
            backend_id: backend_id(),
            backend_prefix: "raw/".to_string(),
            bucket: bucket.to_string(),
            key_prefix: key_prefix.to_string(),
            schedule: None,
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            last_job: None,
            last_started_ms: None,
            write_backend_id: None,
            write_prefix: None,
            write_pattern: pattern.to_string(),
        }
    }

    fn values(values: Vec<Option<Value>>) -> IoResult {
        IoResult::Values(values)
    }

    fn event(event: Event) -> IoResult {
        IoResult::Event(Box::new(event))
    }

    fn fenced(result: Result<Fenced, StorageError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn written(turn: &Turn) -> &[(String, Key, Value)] {
        match turn {
            Ok(Next::Call(IoCall::Write(rows))) => rows,
            other => panic!("expected a write, got {other:?}"),
        }
    }

    fn asked(turn: &Turn) -> &Effect {
        match turn {
            Ok(Next::Call(IoCall::Effect(effect))) => effect,
            other => panic!("expected an effect, got {other:?}"),
        }
    }

    fn record_writes(exists: bool, committed: Option<Ulid>) -> Vec<(String, Key, Value)> {
        recorded(exists, committed).1
    }

    fn recorded(
        exists: bool,
        committed: Option<Ulid>,
    ) -> (CompleteUploadOperation, Vec<(String, Key, Value)>) {
        let mut operation = operation("{dir}{name}");
        operation.compose_blob().unwrap();
        operation.plain_version = Some("v1".to_string());
        let id = operation.version_id.unwrap();
        operation.composed_location = Some(BackendLocation {
            backend: BackendRef::Group(backend_id()),
            storage_class: None,
            root: String::new(),
            storage_bucket: String::new(),
            backend_path: "raw/object".to_string(),
            ulid: id,
            format: StoredFormat::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 3,
            hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![7u8; 32])]),
        });
        operation.final_location = operation.composed_location.clone();
        if let (Some(location), Some(ulid)) = (operation.final_location.as_mut(), committed) {
            location.ulid = ulid;
        }
        let writes = finalize_writes(&mut operation, exists);
        (operation, writes)
    }

    /// Drives a composed upload through its finalize records, with or without the rule.
    fn finalize_writes(
        operation: &mut CompleteUploadOperation,
        exists: bool,
    ) -> Vec<(String, Key, Value)> {
        operation.state = CompleteUploadState::DeleteUploadRecords;
        let turn = operation.next(IoResult::Done);
        let turn = fence_read(operation, turn, exists, None);
        written(&turn).to_vec()
    }

    /// Answers the scan of the rules that read the path with `readers`.
    fn past_readers(
        operation: &mut CompleteUploadOperation,
        turn: Turn,
        readers: &[BackendImport],
    ) -> Turn {
        let Ok(Next::Call(IoCall::Page { space, .. })) = &turn else {
            return turn;
        };
        assert_eq!(space, BACKEND_IMPORT_KEYSPACE);
        let rows = readers
            .iter()
            .map(|rule| (rule.key(), rule.to_bytes().unwrap().into()))
            .collect();
        operation.next(IoResult::Page { rows, next: None })
    }

    /// Answers the read of the rule and of the rows other rules keep of the path.
    fn fence_read(
        operation: &mut CompleteUploadOperation,
        turn: Turn,
        exists: bool,
        other: Option<Value>,
    ) -> Turn {
        let turn = past_readers(operation, turn, &[]);
        let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
            panic!("expected the rule read, got {turn:?}")
        };
        assert_eq!(reads[0].0, BACKEND_IMPORT_KEYSPACE);
        let mut answers = vec![exists.then(|| vec![0u8].into())];
        answers.extend(reads[1..].iter().map(|_| other.clone()));
        operation.next(values(answers))
    }

    #[test]
    fn drops_orphan_record() {
        // A removed rule gets no record: the fenced write stores nothing and the upload fails.
        let mut operation = operation(DEFAULT_PATTERN);
        let turn = operation.compose_blob();
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, CompleteUploadState::WriteIntent);

        let turn = operation.next(fenced(Ok(Fenced::RuleGone)));

        assert!(operation.written_intent.is_empty());
        assert_eq!(turn.err(), Some(CompleteUploadError::ImportRemoved));
    }

    #[test]
    fn keeps_shared_path() {
        // Another rule of the folder recorded the path, so the upload does not take it.
        let (mut operation, _) = recorded(true, None);
        let other = Ulid::from_parts(9, 9);
        // The rule reads the folder, created after the upload was routed.
        let reader = rule(other, "other", "", DEFAULT_PATTERN);
        operation.readers = Default::default();
        operation.state = CompleteUploadState::DeleteUploadRecords;
        let turn = operation.next(IoResult::Done);
        let turn = past_readers(&mut operation, turn, &[reader]);
        let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
            panic!("expected the fence read, got {turn:?}")
        };
        assert_eq!(reads[1].1, object_key(other, "raw/object"));

        let turn = fence_read(&mut operation, turn, true, Some(vec![1].into()));

        assert_eq!(turn.err(), Some(BlobError::PathTaken.into()));
    }

    fn count(writes: &[(String, Key, Value)], keyspace: &str) -> usize {
        writes
            .iter()
            .filter(|(key_space, _, _)| key_space == keyspace)
            .count()
    }

    #[test]
    fn registered_closes_upload() {
        // Adopting a registered version still closes the upload in a distributed bucket.
        let commit = |bound: bool| {
            let (mut operation, _) = recorded(true, None);
            operation.registered = true;
            operation.binding =
                bound.then(
                    || aruna_core::structs::storage::distribution::DistributionBinding {
                        set_id: Ulid::from_bytes([5u8; 16]),
                        member_id: Ulid::from_bytes([6u8; 16]),
                        incarnation: 1,
                        revision: Default::default(),
                    },
                );
            let turn = operation.write_obligation();
            (operation.state, turn)
        };
        let (_, turn) = commit(false);
        assert!(matches!(turn, Ok(Next::Done(_))), "{turn:?}");
        let (state, turn) = commit(true);
        assert_eq!(state, CompleteUploadState::CloseInventory);
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { ref space, .. }))
                if space == aruna_core::keyspaces::RANGE_INDEX_KEYSPACE
        ));
    }

    #[test]
    fn adopts_registered_version() {
        let found = |stored: Option<[u8; 32]>, staged: bool| {
            let (mut operation, _) = recorded(true, None);
            operation.new_blob = staged;
            // The version is read in the finalize transaction before the head moves.
            let turn = operation.write_current_lookup(None);
            let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
                panic!("expected the version read, got {turn:?}")
            };
            assert_eq!(reads[0].0, BLOB_VERSIONS_KEYSPACE);
            let version = stored.map(|hash| {
                let version = BlobVersion::materialized(
                    hash,
                    BackendRef::Group(backend_id()),
                    EncodingClass::Raw,
                    SystemTime::UNIX_EPOCH,
                    UserId::default(),
                    None,
                );
                Value::from(version.to_bytes().unwrap())
            });
            let turn = operation.next(values(vec![version]));
            (operation, turn)
        };
        let page = |rows| IoResult::Page { rows, next: None };
        // An unregistered version reads the delete trail before its head moves.
        let (mut operation, _) = found(None, false);
        let turn = operation.next(values(vec![None]));
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { ref space, .. })) if space == DELETE_TRAIL_KEYSPACE
        ));
        operation.next(page(Vec::new())).unwrap();
        let turn = operation.next(page(Vec::new()));
        assert_eq!(written(&turn)[0].0, BLOB_HEAD_KEYSPACE);
        // A user deleted the version an import had registered: it is not published again.
        let (mut operation, _) = found(None, false);
        operation.next(values(vec![None])).unwrap();
        let record = BlobAuditRecord {
            realm_id: RealmId::from_bytes([3u8; 32]),
            group_id: Ulid::nil(),
            node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
            user_id: UserId::default(),
            kind: aruna_core::structs::storage::delete_audit::BlobAuditKind::DeleteVersion,
            bucket: "bucket".to_string(),
            key: "in/object".to_string(),
            version_id: operation.version_id,
            occurred_at_ms: 1,
        };
        let entry = (Vec::new().into(), record.to_bytes().unwrap().into());
        let turn = operation.next(page(vec![entry]));
        assert_eq!(turn.err(), Some(CompleteUploadError::HistoryDeleted));
        // The same bytes registered by an import: only the upload is cleared, then committed.
        let (mut operation, _) = found(Some([7u8; 32]), false);
        assert_eq!(operation.state, CompleteUploadState::ReadUploadRecord);
        // A location the upload staged for that file goes, so the file counts once.
        let (mut staged, turn) = found(Some([7u8; 32]), true);
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("expected the staged location delete, got {turn:?}")
        };
        assert_eq!(deletes[0].0, BLOB_LOCATIONS_KEYSPACE);
        staged.next(IoResult::Done).unwrap();
        assert_eq!(staged.state, CompleteUploadState::ReadUploadRecord);
        assert!(matches!(operation.write_obligation(), Ok(Next::Done(_))));
        let (_, turn) = found(Some([8u8; 32]), false);
        assert_eq!(turn.err(), Some(CompleteUploadError::VersionExists));
    }

    #[test]
    fn retires_intent() {
        let (mut operation, _) = recorded(true, None);
        let id = operation.version_id.unwrap();
        let keys = intent_keys(Ulid::from_bytes([4u8; 16]), "raw/object", id, true);
        operation.written_intent = keys.clone();
        let turn = operation.next(IoResult::Done);
        // The intent goes in the version transaction, before the replication obligation.
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("expected the intent delete, got {turn:?}")
        };
        // Every intent the compose recorded goes, the tagged path's as well.
        let found: Vec<_> = deletes.iter().map(|(_, key)| key.clone()).collect();
        assert_eq!(found, keys);
        operation.next(IoResult::Done).unwrap();
        assert_eq!(
            operation.state,
            CompleteUploadState::WriteReplicationObligation
        );
    }

    #[test]
    fn fences_import_row() {
        let rows = |exists: bool| count(&record_writes(exists, None), IMPORTED_OBJECT_KEYSPACE);
        assert_eq!(rows(true), 1);
        // A rule removed meanwhile gets no row its removal would miss.
        assert_eq!(rows(false), 0);
    }

    #[test]
    fn drops_deduplicated_version() {
        let versions = |committed| count(&record_writes(true, committed), BACKEND_VERSION_KEYSPACE);
        assert_eq!(versions(None), 1);
        // Dedup keeps an older location at the same path, so the new one gets no version row.
        assert_eq!(versions(Some(Ulid::from_parts(6, 6))), 0);
    }

    /// Answers the intent delete that comes after a refused compose, and returns its key.
    fn past_drop(operation: &mut CompleteUploadOperation, turn: Turn) -> (Key, Turn) {
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("expected the intent delete, got {turn:?}")
        };
        assert_eq!(deletes[0].0, IMPORT_INTENT_KEYSPACE);
        // The compose goes on only once the delete is on disk.
        let turn = operation.next(IoResult::Done);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        (deletes[0].1.clone(), operation.next(IoResult::Done))
    }

    /// Answers the stored and synced write intent that comes before a plain compose.
    fn past_intent(operation: &mut CompleteUploadOperation, turn: Turn) -> Turn {
        if operation.state != CompleteUploadState::WriteIntent {
            return turn;
        }
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))), "{turn:?}");
        operation.next(IoResult::Done)
    }

    fn plain_compose(turn: &Turn) -> PlainPath {
        match asked(turn).as_blob() {
            Some(BlobEffect::Compose {
                plain: Some(plain), ..
            }) => plain.clone(),
            other => panic!("expected a plain compose, got {other:?}"),
        }
    }

    #[test]
    fn orders_intent_acks() {
        // The compose waits for the intent write and then its sync, each answered once.
        let mut operation = operation(DEFAULT_PATTERN);
        operation.compose_blob().unwrap();
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        assert_eq!(operation.state, CompleteUploadState::SyncIntent);
        let turn = operation.next(IoResult::Done);
        plain_compose(&turn);
        assert_eq!(operation.state, CompleteUploadState::ComposeBlob);
    }

    #[test]
    fn composes_plain_path() {
        let mut operation = operation(DEFAULT_PATTERN);
        let turn = operation.compose_blob();

        // No byte moves before the identity of the object is stored.
        assert_eq!(operation.state, CompleteUploadState::WriteIntent);
        let id = operation.version_id.expect("the path names the version");
        let path = format!("raw/object~{id}");
        let import_id = Ulid::from_bytes([4u8; 16]);
        assert_eq!(
            operation.written_intent,
            [intent_key(import_id, &path, id)],
            "a unique path gets one intent"
        );
        let turn = past_intent(&mut operation, turn);
        let plain = plain_compose(&turn);
        assert_eq!(plain.path, path);
        assert_eq!(plain.ulid, id);
    }

    /// Answers the read of the rule's record at the path with a row for `key`, or none.
    fn owner_answer(operation: &mut CompleteUploadOperation, key: Option<String>) -> Turn {
        let row = key.map(|key| {
            let row = ImportedObject::written(Ulid::from_parts(8, 8), key, 1, None);
            row.to_bytes().unwrap().into()
        });
        operation.next(values(vec![row]))
    }

    fn stat(exists: bool, version: Option<&str>) -> IoResult {
        let version = version.map(str::to_string);
        event(Event::blob(BlobEvent::PlainStat { exists, version }))
    }

    fn taken() -> IoResult {
        event(Event::blob(BlobEvent::Error(BlobError::PathTaken)))
    }

    #[test]
    fn falls_back_tagged() {
        let mut operation = operation("{dir}{name}");
        operation.compose_blob().unwrap();
        let id = operation.version_id.unwrap();
        let turn = owner_answer(&mut operation, None);
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "raw/object")
        );
        let turn = operation.next(stat(false, None));
        let plain = plain_compose(&past_intent(&mut operation, turn));
        assert_eq!(plain.path, "raw/object");
        assert!(plain.if_not_exists);

        // Another upload took the free path first; the parts still compose next to it.
        let turn = operation.next(taken());
        // The refused compose moved no byte, so the intent of the free path goes.
        let (key, turn) = past_drop(&mut operation, turn);
        assert_eq!(
            key,
            intent_key(Ulid::from_bytes([4u8; 16]), "raw/object", id)
        );
        let plain = plain_compose(&past_intent(&mut operation, turn));
        assert_eq!(plain.path, format!("raw/object~{id}"));
        assert!(plain.if_not_exists);

        // A taken tagged path is not tried again.
        let turn = operation.next(taken());
        let (_, turn) = past_drop(&mut operation, turn);
        assert_eq!(turn.err(), Some(BlobError::PathTaken.into()));
    }

    #[test]
    fn keeps_foreign_file() {
        // Another key's file with versions is kept; the object composes at its tagged path.
        let mut operation = operation("{dir}{name}");
        operation.compose_blob().unwrap();
        let id = operation.version_id.unwrap();
        owner_answer(&mut operation, Some("other".to_string())).unwrap();
        let turn = operation.next(stat(true, Some("v0")));
        let plain = plain_compose(&past_intent(&mut operation, turn));
        assert_eq!(plain.path, format!("raw/object~{id}"));
        assert!(plain.if_not_exists);
    }

    #[test]
    fn proves_unlisted_owner() {
        // The rules may change during an upload, so a path without a record is never replaced.
        let mut operation = operation("{dir}{name}");
        let routing = operation.routing.as_mut().expect("the upload's routing");
        routing.imports[0].write_prefix = Some("out/".to_string());
        let turn = operation.compose_blob();
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "out/object"),
            "expected the path stat, got {turn:?}"
        );
        let id = operation.version_id.unwrap();
        operation.next(stat(true, Some("v0"))).unwrap();
        let plain = operation.plain_path.as_ref().expect("the compose path");
        assert_eq!(plain.path, format!("out/object~{id}"));
    }

    /// An upload whose provider upload opened at `raw/object` as version `id`, a path the
    /// rule recorded for `owner`.
    fn in_place_for(id: Ulid, owner: Option<String>) -> CompleteUploadOperation {
        let mut operation = operation("{dir}{name}");
        open_at(&mut operation, "raw/object", id, owner);
        operation
    }

    /// Opens the provider upload at `path` as version `id`, recorded for `owner`, and starts
    /// its completion.
    fn open_at(
        operation: &mut CompleteUploadOperation,
        path: &str,
        id: Ulid,
        owner: Option<String>,
    ) {
        let location = BackendLocation {
            backend: BackendRef::Group(backend_id()),
            storage_class: None,
            root: String::new(),
            storage_bucket: String::new(),
            backend_path: path.to_string(),
            ulid: id,
            format: Default::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: HashMap::new(),
        };
        if let Some(upload) = operation.upload_record.as_mut() {
            upload.backend_upload = Some(BackendUpload {
                location,
                upload_id: "provider".to_string(),
                record_id: Ulid::from_parts(1, 1),
            });
        }
        operation.compose_blob().unwrap();
        let turn = owner_answer(operation, owner);
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path: stat, .. }) if stat == path),
            "expected the path stat, got {turn:?}"
        );
        assert_eq!(operation.version_id, Some(id));
    }

    fn in_place(id: Ulid) -> CompleteUploadOperation {
        let key = operation("{dir}{name}").input.key;
        in_place_for(id, Some(key))
    }

    fn provider_condition(turn: &Turn) -> bool {
        match asked(turn).as_blob() {
            Some(BlobEffect::CompleteUpload { if_not_exists, .. }) => *if_not_exists,
            other => panic!("expected the provider completion, got {other:?}"),
        }
    }

    #[test]
    fn completes_in_place() {
        // Only a backend with versions keeps a file that appeared meanwhile at the path.
        let id = Ulid::from_parts(6, 6);
        for (exists, version, if_not_exists) in [
            (false, None, true),
            (true, None, true),
            (true, Some("v0"), false),
        ] {
            let mut operation = in_place(id);
            let turn = operation.next(stat(exists, version));
            let turn = past_intent(&mut operation, turn);
            assert_eq!(provider_condition(&turn), if_not_exists);
        }
        // A file the rule recorded for another key, or never, is kept even with versions.
        for owner in [Some("other".to_string()), None] {
            let mut operation = in_place_for(id, owner);
            let turn = operation.next(stat(true, Some("v0")));
            let turn = past_intent(&mut operation, turn);
            assert!(provider_condition(&turn));
        }

        // The object written in place gets the records of a plain write.
        let mut operation = in_place(id);
        written_in_place(&mut operation);
        let writes = finalize_writes(&mut operation, true);
        assert_eq!(count(&writes, BACKEND_VERSION_KEYSPACE), 1);
        assert_eq!(count(&writes, IMPORTED_OBJECT_KEYSPACE), 1);
    }

    #[test]
    fn keeps_saved_identity() {
        // The upload opened under a suffix pattern; the plain pattern cannot name this key.
        let id = Ulid::from_parts(6, 6);
        let path = format!("raw/report ~{id}");
        let routing = operation("{dir}{name}").routing.unwrap();
        assert_eq!(routing.plain_target("bucket", "in/report ", id), None);
        let opened = || {
            let mut operation = operation("{dir}{name}");
            operation.input.key = "in/report ".to_string();
            let key = operation.input.key.clone();
            open_at(&mut operation, &path, id, Some(key));
            operation
        };
        let mut operation = opened();
        operation.next(stat(false, None)).unwrap();
        assert_eq!(operation.state, CompleteUploadState::WriteIntent);
        assert_eq!(
            operation.written_intent[0],
            intent_key(Ulid::from_bytes([4u8; 16]), &path, id)
        );
        let mut operation = opened();
        written_in_place(&mut operation);
        let writes = finalize_writes(&mut operation, true);
        assert_eq!(count(&writes, IMPORTED_OBJECT_KEYSPACE), 1);
    }

    #[test]
    fn keeps_unclaimed_file() {
        // The rule was removed before completion, so nothing proves the file there is ours.
        let id = Ulid::from_parts(6, 6);
        let mut operation = in_place_for(id, None);
        operation.plain = None;
        operation
            .read_owner((BackendRef::Group(backend_id()), "raw/object".to_string()))
            .unwrap();
        let turn = operation.next(stat(true, Some("v0")));
        assert!(provider_condition(&turn));
    }

    #[test]
    fn reads_path_owner() {
        // An upload opened at a tagged path asks who owns that path, not the plain one.
        let mut operation = in_place(Ulid::from_parts(6, 6));
        let turn = operation.read_owner((
            BackendRef::Group(backend_id()),
            "raw/object~tag".to_string(),
        ));
        let Ok(Next::Call(IoCall::Read(reads))) = turn else {
            panic!("expected the owner read, got {turn:?}")
        };
        let import_id = operation.plain.as_ref().unwrap().import_id;
        assert_eq!(reads[0].1, object_key(import_id, "raw/object~tag"));
    }

    #[test]
    fn checks_ruleless_replay() {
        // An upload opened at a provider path is checked for a registered or deleted version
        // also after its rule was removed.
        let mut operation = in_place(Ulid::from_parts(6, 6));
        operation.plain = None;
        written_in_place(&mut operation);
        let turn = operation.write_current_lookup(None);
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Read(ref reads))) if reads[0].0 == BLOB_VERSIONS_KEYSPACE
        ));
    }

    #[test]
    fn pins_without_rule() {
        // The rule was removed before completion: no import row, but the version stays pinned.
        let mut operation = in_place(Ulid::from_parts(6, 6));
        operation.plain = None;
        written_in_place(&mut operation);
        operation.state = CompleteUploadState::DeleteUploadRecords;
        let turn = operation.next(IoResult::Done);
        let writes = written(&turn);
        assert_eq!(count(writes, BACKEND_VERSION_KEYSPACE), 1);
        assert_eq!(count(writes, IMPORTED_OBJECT_KEYSPACE), 0);
    }

    /// Completes a stat-checked in-place upload with backend version `v1`.
    fn written_in_place(operation: &mut CompleteUploadOperation) {
        let turn = operation.next(stat(false, None));
        past_intent(operation, turn).unwrap();
        let mut location = operation.plain_upload().unwrap().location.clone();
        location.blob_size = 3;
        location.hashes = HashMap::from([(HASH_BLAKE3.to_string(), vec![7u8; 32])]);
        let composed = BlobEvent::PlainWritten {
            location: location.clone(),
            version: Some("v1".to_string()),
            etag: None,
        };
        let mut turn = operation.next(event(Event::blob(composed)));
        // A listed object's intent records the hash of the bytes before the finalize.
        if operation.state == CompleteUploadState::WriteEvidence {
            turn = operation.next(fenced(Ok(Fenced::Written)));
        }
        assert!(
            matches!(turn, Ok(Next::Call(IoCall::Child(_)))),
            "expected the finalize, got {turn:?}"
        );
        assert_eq!(operation.state, CompleteUploadState::Finalize);
        assert_eq!(operation.composed_location.as_ref(), Some(&location));
        // The test goes on as the finalize, which got these from the parent.
        operation.plain_version = Some("v1".to_string());
        operation.final_location = operation.composed_location.clone();
    }

    #[test]
    fn refused_intents_kept() {
        // A create-only completion refused for a live key leaves its file at the path, so its
        // intents record the guard and are marked refused on disk before the refusal answers.
        let mut operation = in_place(Ulid::from_parts(6, 6));
        operation.create_only = true;
        written_in_place(&mut operation);
        let intent = operation.refused_intent().unwrap();
        assert!(intent.refused && intent.condition.create_only);
        assert_eq!(intent.written, Some([7u8; 32]));
        let refused = Err::<CompleteUploadResult, _>(CompleteUploadError::ObjectExists);
        let turn = operation.next(IoResult::Child(ChildOutcome::new(refused)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
        assert_eq!(operation.state, CompleteUploadState::MarkRefusedIntent);
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        let turn = operation.next(IoResult::Done);
        assert_eq!(turn.err(), Some(CompleteUploadError::ObjectExists));
    }

    #[test]
    fn refused_match_kept() {
        // An `If-Match` refusal marks its intents refused as a create-only one does, and the
        // precondition stays the answer, also when the rule went meanwhile.
        let condition = ObjectIfMatch::Strong("abc".to_string());
        for rule_gone in [false, true] {
            let mut operation = in_place(Ulid::from_parts(6, 6));
            operation.if_match = Some(condition.clone());
            written_in_place(&mut operation);
            let intent = operation.refused_intent().unwrap();
            assert!(intent.refused && intent.condition.if_match == Some(condition.clone()));
            let refused = Err::<CompleteUploadResult, _>(CompleteUploadError::PreconditionFailed);
            let turn = operation.next(IoResult::Child(ChildOutcome::new(refused)));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
            assert_eq!(operation.state, CompleteUploadState::MarkRefusedIntent);
            let turn = match rule_gone {
                true => operation.next(fenced(Ok(Fenced::RuleGone))),
                false => {
                    let turn = operation.next(fenced(Ok(Fenced::Written)));
                    assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
                    operation.next(IoResult::Done)
                }
            };
            assert_eq!(turn.err(), Some(CompleteUploadError::PreconditionFailed));
        }
    }

    #[test]
    fn match_reads_registered() {
        // A listed target without a head may already be published by import recovery under
        // the same guard: its registered version finishes the upload, else the refusal stands.
        let refused = |listed: bool, stored: Option<[u8; 32]>| {
            let (mut operation, _) = recorded(true, None);
            operation.if_match = Some(ObjectIfMatch::Any);
            operation.plain.as_mut().unwrap().listed = listed;
            let turn = operation.object_lookup_read(vec![None, None]);
            if !listed {
                return turn;
            }
            assert_eq!(
                operation.state,
                CompleteUploadState::ReadRegistered,
                "{turn:?}"
            );
            let version = stored.map(|hash| {
                let version = BlobVersion::materialized(
                    hash,
                    BackendRef::Group(backend_id()),
                    EncodingClass::Raw,
                    SystemTime::UNIX_EPOCH,
                    UserId::default(),
                    None,
                );
                Value::from(version.to_bytes().unwrap())
            });
            operation.next(values(vec![version]))
        };
        let failed = Some(CompleteUploadError::PreconditionFailed);
        assert_eq!(refused(false, None).err(), failed);
        assert_eq!(refused(true, None).err(), failed);
        assert!(refused(true, Some([7u8; 32])).is_ok());
    }

    #[test]
    fn unused_paths_unproven() {
        // A compose that fell back to the tagged path stamps the composed hash on that path's
        // intent only; the unused free path's refused intent proves no file there.
        let id = Ulid::from_parts(6, 6);
        let mut operation = in_place(id);
        operation.create_only = true;
        written_in_place(&mut operation);
        let import_id = Ulid::from_bytes([4u8; 16]);
        let tagged = tagged_path("raw/object", id);
        let mut location = operation.composed_location.clone().unwrap();
        location.backend_path = tagged.clone();
        operation.composed_location = Some(location);
        operation.written_intent = intent_keys(import_id, "raw/object", id, true);
        let rows = operation.refused_rows().unwrap().unwrap();
        let hash_of = |path: &str| {
            let key = intent_key(import_id, path, id);
            let (_, _, value) = rows.iter().find(|(_, row, _)| *row == key).unwrap();
            WriteIntent::from_bytes(value.as_ref()).unwrap().written
        };
        assert_eq!(hash_of(&tagged), Some([7u8; 32]));
        assert_eq!(hash_of("raw/object"), None);
    }

    #[test]
    fn taken_in_place() {
        // A file that took the free path first fails the upload; its parts cannot move.
        let mut operation = in_place(Ulid::from_parts(6, 6));
        let turn = operation.next(stat(false, None));
        past_intent(&mut operation, turn).unwrap();
        let turn = operation.next(taken());
        let (_, turn) = past_drop(&mut operation, turn);
        assert_eq!(turn.err(), Some(BlobError::PathTaken.into()));
    }

    #[test]
    fn keeps_provider_layout() {
        // An upload opened before the rule assembles in Aruna's own layout.
        let mut operation = operation(DEFAULT_PATTERN);
        let location = BackendLocation {
            backend: BackendRef::Group(backend_id()),
            storage_class: None,
            root: String::new(),
            storage_bucket: "data".to_string(),
            backend_path: "bucket/in/object".to_string(),
            ulid: Ulid::from_parts(6, 6),
            format: Default::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: HashMap::new(),
        };
        if let Some(upload) = operation.upload_record.as_mut() {
            upload.backend_upload = Some(BackendUpload {
                location,
                upload_id: "provider".to_string(),
                record_id: Ulid::from_parts(1, 1),
            });
        }
        let turn = operation.compose_blob();
        assert!(matches!(
            (asked(&turn)).as_blob(),
            Some(BlobEffect::CompleteUpload { .. })
        ));
    }

    fn row(value: Option<Vec<u8>>) -> IoResult {
        values(vec![value.map(Into::into)])
    }

    #[test]
    fn reuses_current_file() {
        use aruna_core::structs::storage::format::StoredLayout;
        // A completed upload of the current version's bytes reads that version's file.
        let (mut operation, _) = recorded(false, None);
        let written = operation.composed_location.clone().unwrap();
        let mut old = written.clone();
        (old.ulid, old.backend_path) = (Ulid::from_parts(8, 8), "raw/object~old".to_string());
        old.format.layout = StoredLayout::Plain(old.ulid);
        operation.plain_version = Some("v2".to_string());
        (operation.dedup, operation.dedup_checked) = (None, false);
        let turn = operation.check_hash_lookup();
        let Ok(Next::Call(IoCall::Read(reads))) = turn else {
            panic!("expected the head read, got {turn:?}")
        };
        assert_eq!(reads[0].0, BLOB_HEAD_KEYSPACE);
        let head = CurrentVersionPointer::new(Ulid::from_parts(6, 6));
        operation.next(row(Some(head.to_bytes().unwrap()))).unwrap();
        let version = BlobVersion::materialized(
            [7u8; 32],
            BackendRef::Group(backend_id()),
            old.format.encoding(),
            SystemTime::UNIX_EPOCH,
            UserId::default(),
            None,
        );
        operation
            .next(row(Some(version.to_bytes().unwrap())))
            .unwrap();
        operation.next(row(Some(old.to_bytes().unwrap()))).unwrap();
        operation.next(row(Some(b"v1".to_vec()))).unwrap();
        operation.next(row(None)).unwrap();
        assert_eq!(operation.final_location.as_ref(), Some(&old));
        // The assembled file is released after the commit, at its exact backend version.
        let writes = operation
            .plain_records(true, Ulid::from_bytes([9; 16]))
            .unwrap();
        let release = writes
            .iter()
            .find(|(space, ..)| space == BLOB_CLEANUP_KEYSPACE)
            .map(|(_, _, value)| BlobCleanupWork::from_bytes(value).unwrap());
        let Some(BlobCleanupWork::ReleaseRenamed {
            location, version, ..
        }) = release
        else {
            panic!("expected the release of the assembled file, got {writes:?}")
        };
        assert_eq!((location, version.as_str()), (written, "v2"));
        // Without a backend version the assembled file stays the version's own.
        let (mut operation, _) = recorded(false, None);
        (operation.plain_version, operation.dedup_checked) = (None, false);
        operation.check_hash_lookup().unwrap();
        assert_eq!(operation.state, CompleteUploadState::CheckHashLookup);
    }
}
