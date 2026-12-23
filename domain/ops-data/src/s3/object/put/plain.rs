//! Writes a version to its path in the tenant's folders under a backend import rule.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::fenced::{Fenced, FencedWrite};
use super::{PutObjectError, PutObjectOperation, PutObjectState, Turn};
use crate::s3::object::head::{HeadMatch, match_head, match_location};
use crate::s3::usage::LinkDelta;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BACKEND_VERSION_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    FILE_PROOF_KEYSPACE, IMPORT_COUNT_KEYSPACE, IMPORT_INTENT_KEYSPACE, IMPORTED_OBJECT_KEYSPACE,
};
use aruna_core::rows::read_row;
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, PlainPath, WriteIntent, WritePrecondition, import_key,
    intent_key, object_key, tagged_path, version_key,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobHeadKey, BlobVersion, CurrentVersionPointer, ResolvedBackend,
};
use aruna_core::structs::storage::distribution::hint::mint_version;
use aruna_core::structs::storage::overflow::{BucketOverflow, count_key};
use aruna_core::structs::storage::proof::adopted_key;
use aruna_core::structs::storage::routing::PlainTarget;
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, Value};
use std::time::Duration;
use tracing::warn;
use ulid::Ulid;

/// The path a write takes, the backend it resolved to and the backend version it got.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct PlainWrite {
    pub(super) target: PlainTarget,
    /// The provider buckets that may hold the key, until their records pick the target.
    places: Vec<PlainTarget>,
    resolved: ResolvedBackend,
    pub(super) version: Option<String>,
    pub(super) etag: Option<String>,
    /// The file at the path may be replaced: the rule recorded it for this key.
    owned: bool,
    /// What the provider bucket for new files counted before this write, if it has limits.
    counts: Option<BucketCounters>,
}

/// Rows an import commits with its version; the rule must still exist in that transaction.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ImportRows {
    import_id: Ulid,
    pub(super) writes: Vec<(&'static str, Key, Value)>,
    /// Values the transaction must still read, or the write fails with `HeadChanged`.
    guards: Vec<(&'static str, Key, Option<Value>)>,
    /// Write intents the committed version makes obsolete.
    retired: Vec<Key>,
    /// Whether the rule records the file already, read only where files count against a limit.
    recorded: Option<bool>,
}

impl PutObjectOperation {
    /// Plain paths only where routing sends the key to the rule's write backend, and only for
    /// raw bytes; an encrypting bucket keeps Aruna's own layout. The place of a new key is first.
    pub(super) fn plain_places(&mut self, resolved: &ResolvedBackend) -> Vec<PlainTarget> {
        let request = &self.config.request;
        let id = self
            .version_id
            .unwrap_or_else(|| mint_version(self.ids.mint(self.now_ms), self.set_hint));
        let routing = &self.config.routing;
        let mut places = routing.plain_targets(&request.bucket, &request.key, id);
        places.retain(|place| place.backend == resolved.backend);
        let Some(first) = places.first() else {
            return places;
        };
        if self.seal_plan.is_some() {
            warn!(
                import_id = %first.import_id,
                bucket = %request.bucket,
                "Encrypting bucket keeps Aruna's layout for an import folder"
            );
            return Vec::new();
        }
        self.version_id = Some(id);
        places
    }

    /// Nothing at a tenant path is ever deleted, so the write counts as adopted from here on.
    /// A same-name write first looks at the path; no lock is held.
    pub(super) fn start_plain(
        &mut self,
        places: Vec<PlainTarget>,
        resolved: ResolvedBackend,
    ) -> Turn {
        let target = places.first().cloned();
        let target = target.ok_or(PutObjectError::InvalidOperationState)?;
        self.adopted = true;
        self.plain = Some(PlainWrite {
            // Only a record proves a mapped path the key's own.
            owned: !target.listed && !target.mapped,
            target,
            places,
            resolved,
            version: None,
            etag: None,
            counts: None,
        });
        if self.create_only || self.if_match.is_some() {
            let request = &self.config.request;
            let key = BlobHeadKey::new(&request.bucket, &request.key).to_bytes()?;
            return self.call(
                PutObjectState::CheckCreateHead,
                read_row(BLOB_HEAD_KEYSPACE, key),
            );
        }
        self.continue_plain()
    }

    pub(super) fn create_head_read(&mut self, value: Option<Value>) -> Turn {
        let Some(bytes) = value else {
            if self.if_match.is_some() {
                return Err(PutObjectError::PreconditionFailed);
            }
            return self.continue_plain();
        };
        let pointer = CurrentVersionPointer::from_bytes(bytes.as_ref())?;
        let key = self.version_key(pointer.version_id).to_bytes()?;
        self.call(
            PutObjectState::CheckCreateLiveness,
            read_row(BLOB_VERSIONS_KEYSPACE, key),
        )
    }

    pub(super) fn create_liveness_read(&mut self, value: Option<Value>) -> Turn {
        let head = value.and_then(|bytes| BlobVersion::from_bytes(bytes.as_ref()).ok());
        let live = head.as_ref().is_some_and(|version| !version.is_deleted());
        if self.create_only && live {
            return Err(PutObjectError::ObjectExists);
        }
        if let Some(expected) = self.if_match.as_ref() {
            match match_head(head.as_ref(), expected) {
                HeadMatch::Matched => {}
                HeadMatch::Refused => return Err(PutObjectError::PreconditionFailed),
                HeadMatch::Read(call) => {
                    return self.call(PutObjectState::CheckCreateLocation, call);
                }
            }
        }
        self.continue_plain()
    }

    pub(super) fn create_location_read(&mut self, value: Option<Value>) -> Turn {
        let expected = self
            .if_match
            .as_ref()
            .ok_or(PutObjectError::InvalidOperationState)?;
        if !match_location(expected, value) {
            return Err(PutObjectError::PreconditionFailed);
        }
        self.continue_plain()
    }

    /// The records of the paths decide first which provider bucket takes the write and whether
    /// the file there may be replaced.
    fn continue_plain(&mut self) -> Turn {
        let plain = self
            .plain
            .as_ref()
            .ok_or(PutObjectError::InvalidOperationState)?;
        // A path no other write takes needs its record only to pick or to count.
        let target = &plain.target;
        let reads = target.same_name || target.limits.is_some() || plain.places.len() > 1;
        match places_call(&plain.places).filter(|_| reads) {
            Some(read) => self.call(PutObjectState::ReadPlainOwner, read),
            None => self.approach_path(),
        }
    }

    fn approach_path(&mut self) -> Turn {
        let plain = self
            .plain
            .as_ref()
            .ok_or(PutObjectError::InvalidOperationState)?;
        let path = plain.target.path.clone();
        let folder_create = self.create_only && path.ends_with('/');
        if !plain.target.same_name && !folder_create {
            return self.write_plain(path, false);
        }
        self.stat_plain()
    }

    fn stat_plain(&mut self) -> Turn {
        let plain = self.plain.as_ref();
        let plain = plain.ok_or(PutObjectError::InvalidOperationState)?;
        let stat = BlobEffect::StatPlain {
            backend: plain.target.backend.clone(),
            path: plain.target.path.clone(),
        };
        self.effect(PutObjectState::StatPlain, Effect::blob(stat))
    }

    pub(super) fn plain_owner(&mut self, values: Vec<Option<Value>>) -> Turn {
        let plain = self.plain.as_mut();
        let plain = plain.ok_or(PutObjectError::InvalidOperationState)?;
        let places = std::mem::take(&mut plain.places);
        let placed = pick_place(&places, &values, &self.config.request.key);
        let placed = placed.map_err(PutObjectError::BlobWriteFailed)?;
        let placed = placed.ok_or(PutObjectError::InvalidOperationState)?;
        (plain.target, plain.owned, plain.counts) = (placed.target, placed.owned, placed.counts);
        self.approach_path()
    }

    pub(super) fn plain_stat(&mut self, event: Event) -> Turn {
        let (Some(plain), Some(id)) = (self.plain.as_ref(), self.version_id) else {
            return Err(PutObjectError::InvalidOperationState);
        };
        match event.into_blob() {
            Ok(BlobEvent::PlainStat { exists, version }) => {
                if self.create_only && exists {
                    return Err(PutObjectError::ObjectExists);
                }
                if self.create_only && plain.target.path.ends_with('/') {
                    return self.write_plain(plain.target.path.clone(), true);
                }
                let replaces = !self.create_only && version.is_some() && plain.owned;
                let (path, if_not_exists) =
                    same_name_path(&plain.target.path, id, exists, replaces);
                self.write_plain(path, if_not_exists)
            }
            Ok(BlobEvent::Error(error)) => Err(PutObjectError::BlobWriteFailed(error)),
            _ => Err(PutObjectError::InvalidOperationState),
        }
    }

    fn write_plain(&mut self, path: String, if_not_exists: bool) -> Turn {
        let (Some(plain), Some(ulid)) = (self.plain.as_ref(), self.version_id) else {
            return Err(PutObjectError::InvalidOperationState);
        };
        let blob = self.config.request.body.take();
        let blob = blob.ok_or(PutObjectError::MissingBody)?;
        let intent = self.plain_intent();
        let import_id = plain.target.import_id;
        let keys = intent_keys(import_id, &path, ulid, if_not_exists);
        let exact = self.create_only
            && (plain.target.same_name || path.ends_with('/'))
            && path == plain.target.path;
        let write = Effect::blob(BlobEffect::WritePlain {
            resolved: plain.resolved.clone(),
            plain: PlainPath {
                path,
                ulid,
                version_id: ulid,
                if_not_exists,
                exact,
            },
            created_by: self.config.user_id,
            blob,
        });
        let Some(intent) = intent else {
            return self.effect(PutObjectState::WriteBlob, write);
        };
        let rule = self.rule_fence();
        let rule = rule.ok_or(PutObjectError::InvalidOperationState)?;
        let rows = intent_rows(&keys, &intent)?;
        self.written_intent = keys;
        self.pending_write = Some(write.into());
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        self.call(PutObjectState::WriteIntent, fence)
    }

    /// Whether this is a plain write to the folder of an import rule.
    pub(super) fn listed_write(&self) -> bool {
        self.plain.as_ref().is_some_and(|plain| plain.target.listed)
    }

    /// The identity of a listed plain write, without its written bytes.
    fn plain_intent(&self) -> Option<WriteIntent> {
        let plain = self.plain.as_ref().filter(|plain| plain.target.listed)?;
        Some(WriteIntent {
            key: self.config.request.key.clone(),
            version_id: self.version_id?,
            backend: plain.target.backend.clone(),
            created_by: self.config.user_id,
            written: None,
            mover: None,
            condition: WritePrecondition {
                create_only: self.create_only,
                if_match: self.if_match.clone(),
            },
            refused: false,
        })
    }

    /// Marks the written intent refused on disk once foreground publication rejects the write's
    /// precondition so backend import recovery never promotes or resurrects a refused write.
    pub(super) fn mark_refused_intent(
        &mut self,
        error: PutObjectError,
    ) -> Result<Turn, PutObjectError> {
        if self.written_intent.is_empty() {
            return Err(error);
        }
        let (Some(mut intent), Some(rule), Some(plain)) =
            (self.plain_intent(), self.rule_fence(), self.plain.as_ref())
        else {
            return Err(error);
        };
        intent.written = self
            .get_written_location()
            .and_then(|written| written.get_blake3())
            .and_then(|hash| hash.try_into().ok());
        intent.refused = true;
        let mut keys = self.written_intent.clone();
        if let Some(written) = self.get_written_location() {
            let written_key = intent_key(
                plain.target.import_id,
                &written.backend_path,
                intent.version_id,
            );
            if !keys.contains(&written_key) {
                keys.push(written_key);
            }
        }
        let rows = match intent_rows(&keys, &intent) {
            Ok(rows) => rows,
            Err(conv) => return Ok(Err(conv.into())),
        };
        self.refused_error = Some(error);
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        Ok(self.call(PutObjectState::MarkRefusedIntent, fence))
    }

    pub(super) fn refused_intent_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written) => self.call(PutObjectState::SyncRefusedIntent, IoCall::Sync),
            Ok(Fenced::RuleGone) => {
                self.state = PutObjectState::Error;
                Err(self
                    .refused_error
                    .take()
                    .unwrap_or(PutObjectError::PreconditionFailed))
            }
            Err(error) => {
                self.state = PutObjectState::Error;
                Err(error.into())
            }
        }
    }

    /// Records the hash of the written bytes in the intent of the path they reached. A lost
    /// record leaves the intent unproven, which an import reports instead of trusting.
    pub(super) fn write_evidence(&mut self) -> Option<Turn> {
        let mut intent = self
            .plain_intent()
            .filter(|_| !self.written_intent.is_empty())?;
        let (plain, written) = (self.plain.as_ref()?, self.get_written_location()?);
        intent.written = Some(written.get_blake3()?.try_into().ok()?);
        let key = intent_key(
            plain.target.import_id,
            &written.backend_path,
            intent.version_id,
        );
        let (rows, rule) = (intent_rows(&[key], &intent), self.rule_fence()?);
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => return Some(Err(error.into())),
        };
        let fence = IoCall::child(FencedWrite::new(rule, rows));
        Some(self.call(PutObjectState::WriteEvidence, fence))
    }

    /// The hash is stored with a read of the rule; a removed rule gets none, and the write
    /// goes on as one without its rule.
    pub(super) fn evidence_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written | Fenced::RuleGone) => self.read_stored_copy(),
            Err(error) => Err(error.into()),
        }
    }

    /// Bytes move only once their identity is stored with a read of the rule and synced to
    /// disk; a removed rule stores nothing and refuses the write.
    pub(super) fn intent_written(&mut self, result: IoResult) -> Turn {
        match result.child::<Fenced, StorageError>()? {
            Ok(Fenced::Written) => self.call(PutObjectState::SyncIntent, IoCall::Sync),
            Ok(Fenced::RuleGone) => {
                self.written_intent.clear();
                Err(PutObjectError::ImportRemoved)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn intent_synced(&mut self, result: IoResult) -> Turn {
        result.done()?;
        let write = self.pending_write.take();
        let write = write.ok_or(PutObjectError::InvalidOperationState)?;
        self.call(PutObjectState::WriteBlob, write)
    }

    /// A refused conditional write moved no byte, so its intent must not claim the path; the
    /// write fails as taken once the intents are gone for good.
    pub(super) fn drop_intent(&mut self) -> Turn {
        if self.written_intent.is_empty() {
            return Err(if self.create_only {
                PutObjectError::ObjectExists
            } else {
                PutObjectError::BlobWriteFailed(BlobError::PathTaken)
            });
        }
        let space = IMPORT_INTENT_KEYSPACE;
        let deletes = (self.written_intent.iter()).map(|key| (space, key.clone()));
        let call = IoCall::Delete(deletes.collect());
        self.call(PutObjectState::DropIntent, call)
    }

    /// Rows committed with the version only while the import rule `import_id` exists.
    pub fn with_import_rows(
        mut self,
        import_id: Ulid,
        writes: Vec<(&'static str, Key, Value)>,
    ) -> Self {
        let guards = Vec::new();
        self.import_rows = Some(ImportRows {
            import_id,
            writes,
            guards,
            retired: Vec::new(),
            recorded: None,
        });
        self
    }

    /// Deletes the write intent `key` in the version transaction that registers its file.
    pub fn with_retired_intent(mut self, key: Key) -> Self {
        if let Some(rows) = self.import_rows.as_mut() {
            rows.retired.push(key);
        }
        self
    }

    /// The intents of this write and its import rows, gone once the version commits.
    fn retired_intents(&self) -> Vec<(&'static str, Key)> {
        let rows = self
            .import_rows
            .iter()
            .flat_map(|rows| rows.retired.clone());
        let keys = rows.chain(self.written_intent.iter().cloned());
        keys.map(|key| (IMPORT_INTENT_KEYSPACE, key)).collect()
    }

    /// The import rows are written; the obsolete intents go in the same transaction.
    pub(super) fn plain_written(&mut self) -> Turn {
        let deletes = self.retired_intents();
        if deletes.is_empty() {
            return self.finish_publish();
        }
        self.call(PutObjectState::RetireIntents, IoCall::Delete(deletes))
    }

    /// Refuses the version while the delete trail shows `version_id`, or the key without a
    /// head, removed on purpose. The trail is read in the version transaction.
    pub fn with_trail_check(mut self, version_id: Ulid) -> Self {
        self.trail_scan = Some(super::trail::TrailScan::new(version_id));
        self
    }

    /// Values the version transaction must still read before it writes the import rows.
    pub fn with_import_guards(mut self, guards: Vec<(&'static str, Key, Option<Value>)>) -> Self {
        if let Some(rows) = self.import_rows.as_mut() {
            rows.guards = guards;
        }
        self
    }

    /// Values the version transaction reads with the rule: the import guards, and for a
    /// listed write the records other rules sharing the folder would keep of the written path.
    fn fence_guards(&self) -> Vec<(&'static str, Key, Option<Value>)> {
        let mut guards = self
            .import_rows
            .as_ref()
            .map_or_else(Vec::new, |rows| rows.guards.clone());
        let plain = self.plain.as_ref().filter(|plain| plain.target.listed);
        if let (Some(plain), Some(written)) = (plain, self.get_written_location()) {
            let path = &written.backend_path;
            guards.extend(plain.target.shared.iter().map(|import_id| {
                let key = object_key(*import_id, path);
                (IMPORTED_OBJECT_KEYSPACE, key, None)
            }));
        }
        guards
    }

    /// The record an import writes for a file in a provider bucket with limits.
    fn limited_record(&self) -> Option<Key> {
        let (rows, routing) = (self.import_rows.as_ref()?, &self.config.routing);
        let overflow = routing.overflows.get(&self.config.request.bucket)?;
        let linked = |rule: &BackendImport| {
            rule.import_id == rows.import_id && rule.mapped_bucket().is_some()
        };
        if overflow.limits.is_none() || !routing.imports.iter().any(linked) {
            return None;
        }
        let mut records = rows.writes.iter();
        let record = records.find(|(space, ..)| *space == IMPORTED_OBJECT_KEYSPACE);
        record.map(|(_, key, _)| key.clone())
    }

    /// Reads whether the rule records an imported file already, before the file is counted.
    pub(super) fn read_import_record(&mut self) -> Option<Turn> {
        let key = self.limited_record()?;
        if self.import_rows.as_ref()?.recorded.is_some() {
            return None;
        }
        let read = read_row(IMPORTED_OBJECT_KEYSPACE, key);
        Some(self.call(PutObjectState::ReadImportRecord, read))
    }

    pub(super) fn import_record_read(&mut self, value: Option<Value>) -> Turn {
        let rows = self.import_rows.as_mut();
        let rows = rows.ok_or(PutObjectError::InvalidOperationState)?;
        rows.recorded = Some(value.is_some());
        self.charge_usage()
    }

    /// What this write adds to a provider bucket with limits. A file that gives way to the
    /// current version's is released again, and an imported one counts at its first record.
    pub(super) fn link_delta(&self) -> Option<LinkDelta> {
        let written = self.get_written_location()?;
        if let Some(rows) = self.import_rows.as_ref() {
            return (rows.recorded == Some(false)).then_some(LinkDelta {
                import_id: rows.import_id,
                objects: 1,
                bytes: written.blob_size,
            });
        }
        let plain = self.plain.as_ref().filter(|_| self.dedup.is_none())?;
        let replaces = plain.owned && written.backend_path == plain.target.path;
        added_file(&plain.target, replaces, written)
    }

    /// The call after the commit that has the next provider bucket opened.
    pub(super) fn opening_call(&self) -> Option<IoCall> {
        let overflow = (self.config.routing.overflows).get(&self.config.request.bucket);
        let counts = self.plain.as_ref().and_then(|plain| plain.counts);
        // A version an import registered first was counted there.
        let added = self.link_delta().filter(|_| self.usage_update.is_some());
        opening_wake(overflow, (counts, added), self.now_ms)
    }

    /// The rule whose existence the version transaction must read before its rows.
    fn rule_fence(&self) -> Option<Key> {
        let import_id = match (&self.import_rows, &self.plain) {
            (Some(rows), _) => rows.import_id,
            (None, Some(plain)) if plain.target.listed => plain.target.import_id,
            _ => return None,
        };
        Some(import_key(self.config.group_id, import_id))
    }

    pub(super) fn plain_records(&mut self) -> Option<Turn> {
        // Which other rules read the written path is read in this transaction.
        if self.listed_write() && self.rule_exists.is_none() && !self.readers.done() {
            let page = self.readers.page_call(self.config.group_id);
            return Some(self.call(PutObjectState::ReadReaders, page));
        }
        if self.rule_exists.is_none()
            && let Some(key) = self.rule_fence()
        {
            let rule = (BACKEND_IMPORT_KEYSPACE, key);
            let guards = self.fence_guards();
            let guards = guards.into_iter().map(|(space, key, _)| (space, key));
            let reads = std::iter::once(rule).chain(guards).collect();
            return Some(self.call(PutObjectState::ReadImportRule, IoCall::Read(reads)));
        }
        if self.import_rows.is_some()
            && self.rule_exists == Some(true)
            && let Some(turn) = self.trail_page().or_else(|| self.rule_page())
        {
            return Some(turn);
        }
        let mut writes = Vec::new();
        // A deduplicated version reads the older location, so it needs no version row.
        let (output, written) = (self.get_output(), self.get_written_location());
        let fresh = output
            .zip(written)
            .is_some_and(|(output, written)| output.ulid == written.ulid);
        if let Some(rows) = self.import_rows.as_ref() {
            if self.rule_exists != Some(true) {
                return Some(Err(PutObjectError::ImportRemoved));
            }
            let pinned = (rows.writes.iter()).any(|(space, ..)| *space == BACKEND_VERSION_KEYSPACE);
            for (space, key, value) in rows.writes.iter().cloned() {
                match space {
                    // A kept provider version pins reads, so the proof beside it is not needed.
                    FILE_PROOF_KEYSPACE if fresh && pinned => {}
                    _ if fresh => writes.push((space, key, value)),
                    BACKEND_VERSION_KEYSPACE => {}
                    // A proof follows only onto an older location of the same file and bytes.
                    FILE_PROOF_KEYSPACE => {
                        let moved = output
                            .zip(written)
                            .and_then(|(adopted, file)| adopted_key(&key, file, adopted));
                        writes.extend(moved.map(|key| (space, key, value)));
                    }
                    _ => writes.push((space, key, value)),
                }
            }
        }
        if let Some(plain) = self.plain.as_ref() {
            let (Some(_), Some(written)) = (output, written) else {
                return None;
            };
            let version = plain.version.as_deref().filter(|_| fresh);
            let record = PlainRecord {
                target: &plain.target,
                written,
                version,
                etag: plain.etag.as_deref(),
                version_id: self.version_id?,
                key: &self.config.request.key,
            };
            match record.writes(self.rule_exists == Some(true)) {
                Ok(rows) => writes.extend(rows),
                Err(error) => return Some(Err(error.into())),
            }
            let release = self.ids.mint(self.now_ms);
            match self.dedup_release(release).transpose() {
                Ok(release) => writes.extend(release),
                Err(error) => return Some(Err(error.into())),
            }
        }
        if writes.is_empty() {
            // A write without records, as after its rule went, still retires its intents.
            let deletes = self.retired_intents();
            if self.plain.is_none() || deletes.is_empty() {
                return None;
            }
            return Some(self.call(PutObjectState::RetireIntents, IoCall::Delete(deletes)));
        }
        Some(self.call(PutObjectState::WritePlainRecords, IoCall::Write(writes)))
    }

    pub(super) fn readers_read(&mut self, page: (Vec<(Key, Value)>, Option<Key>)) -> Turn {
        let path = (self.get_written_location()).map(|written| written.backend_path.clone());
        let (Some(plain), Some(path)) = (self.plain.as_mut(), path) else {
            return Err(PutObjectError::InvalidOperationState);
        };
        let target = (plain.target.import_id, &plain.target.backend, path.as_str());
        let read = self.readers.read_page(page, target);
        match read.map_err(|_| PutObjectError::InvalidOperationState)? {
            Some(readers) => {
                plain.target.shared = readers;
                self.write_cleanup_row()
            }
            None => {
                let page = self.readers.page_call(self.config.group_id);
                Ok(Next::Call(page))
            }
        }
    }

    pub(super) fn import_rule_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let guards = self.fence_guards();
        let Some((rule, seen)) = values.split_first() else {
            return Err(PutObjectError::InvalidOperationState);
        };
        let expected = guards.iter().map(|(_, _, value)| value);
        if seen.len() != guards.len() || !seen.iter().eq(expected) {
            // Another rule recorded the written path, so the file there is its own.
            return Err(match (self.import_rows.is_some(), self.create_only) {
                (true, _) => PutObjectError::HeadChanged,
                (false, true) => PutObjectError::ObjectExists,
                (false, false) => PutObjectError::BlobWriteFailed(BlobError::PathTaken),
            });
        }
        self.rule_exists = Some(rule.is_some());
        self.write_cleanup_row()
    }
}

/// Where a same-name write goes and whether it must find the path free. A free path takes
/// the file; a backend with versions keeps the replaced bytes; else a tagged path is used.
pub fn same_name_path(path: &str, id: Ulid, exists: bool, versioned: bool) -> (String, bool) {
    match (exists, versioned) {
        (false, _) => (path.to_string(), true),
        (true, true) => (path.to_string(), false),
        (true, false) => (tagged_path(path, id), true),
    }
}

/// Reads the rule's record of the path, where the rule records its files; another rule's or
/// an unknown file there is never replaced.
pub fn owner_call(target: &PlainTarget) -> Option<IoCall> {
    let key = object_key(target.import_id, &target.path);
    target
        .listed
        .then(|| aruna_core::rows::read_row(IMPORTED_OBJECT_KEYSPACE, key))
}

/// Whether the record row `owner_call` read names `key`. A record without a key proves no
/// owner, since several keys can give the same path.
pub fn path_owned(value: Option<&[u8]>, key: &str) -> Result<bool, BlobError> {
    let Some(value) = value else {
        return Ok(false);
    };
    let row = ImportedObject::from_bytes(value)?;
    Ok(row.key.as_deref() == Some(key))
}

/// Reads what each place records at its path, where the rules record their files, and the
/// counts of the first place if it has limits.
pub fn places_call(places: &[PlainTarget]) -> Option<IoCall> {
    let first = places.first().filter(|first| first.listed)?;
    let records = places.iter().map(|place| {
        let key = object_key(place.import_id, &place.path);
        (IMPORTED_OBJECT_KEYSPACE, key)
    });
    let counts = (first.limits).map(|_| (IMPORT_COUNT_KEYSPACE, count_key(first.import_id)));
    Some(IoCall::Read(records.chain(counts).collect()))
}

/// Where a write goes.
#[derive(Clone, Debug, PartialEq)]
pub struct Placed {
    pub target: PlainTarget,
    /// The rule recorded the file at the path for this key, so it may be replaced.
    pub owned: bool,
    /// What the provider bucket for new files counted before this write, if it has limits.
    pub counts: Option<BucketCounters>,
}

/// Picks the place whose record names `key`, else the first one, which takes new files; `None`
/// when `values` do not answer [`places_call`].
pub fn pick_place(
    places: &[PlainTarget],
    values: &[Option<Value>],
    key: &str,
) -> Result<Option<Placed>, BlobError> {
    let limited = places.first().is_some_and(|first| first.limits.is_some());
    let Some((records, counts)) = values.split_at_checked(places.len()) else {
        return Ok(None);
    };
    if counts.len() != usize::from(limited) {
        return Ok(None);
    }
    let mut picked = places.first().map(|first| (first, None));
    for (place, record) in places.iter().zip(records) {
        let Some(record) = record.as_deref() else {
            continue;
        };
        let named = ImportedObject::from_bytes(record)?.key;
        // An older record without a key keeps the key of its path, unless rules map it.
        if named.as_deref().map_or(!place.mapped, |named| named == key) {
            picked = Some((place, named));
            break;
        }
    }
    // A provider bucket that counted nothing yet has no row.
    let counts = match counts.first() {
        Some(Some(row)) => Some(BucketCounters::from_bytes(row)?),
        Some(None) => Some(BucketCounters::default()),
        None => None,
    };
    Ok(picked.map(|(target, named)| Placed {
        target: target.clone(),
        owned: named.is_some(),
        counts,
    }))
}

/// What the file `written` adds to a provider bucket with limits; one that `replaces` a counted
/// file at its path adds only bytes.
pub fn added_file(
    target: &PlainTarget,
    replaces: bool,
    written: &BackendLocation,
) -> Option<LinkDelta> {
    let counted = target.listed && target.limits.is_some();
    counted.then(|| LinkDelta {
        import_id: target.import_id,
        objects: u64::from(!replaces),
        bytes: written.blob_size,
    })
}

/// Wakes the schedule that opens the next provider bucket, when `added` brings `counts` to a
/// limit of the one that takes new files.
pub fn opening_wake(
    overflow: Option<&BucketOverflow>,
    (counts, added): (Option<BucketCounters>, Option<LinkDelta>),
    now_ms: u64,
) -> Option<IoCall> {
    let (overflow, counts, added) = (overflow?, counts?, added?);
    let counts = BucketCounters {
        objects: counts.objects.saturating_add(added.objects),
        logical_bytes: counts.logical_bytes.saturating_add(added.bytes),
        ..counts
    };
    let full = added.import_id == overflow.open && overflow.wakes(&counts, now_ms);
    full.then(|| {
        IoCall::task(TaskEffect::ShortenTimer {
            key: TaskKey::RunBackendImports,
            after: Duration::ZERO,
        })
    })
}

/// What a plain write commits with its version.
pub struct PlainRecord<'a> {
    pub target: &'a PlainTarget,
    pub written: &'a BackendLocation,
    pub version: Option<&'a str>,
    /// The backend's ETag of the written file, so its first listing needs no read.
    pub etag: Option<&'a str>,
    pub version_id: Ulid,
    pub key: &'a str,
}

impl PlainRecord<'_> {
    /// The backend version lets older versions read their own bytes after an overwrite; the
    /// import row, written only while the rule exists, keeps its importer from importing them.
    pub fn writes(
        &self,
        rule_exists: bool,
    ) -> Result<Vec<(&'static str, Key, Value)>, ConversionError> {
        let mut writes: Vec<_> = self
            .version
            .map(|version| version_row(self.written, version))
            .into_iter()
            .collect();
        if self.target.listed && rule_exists {
            let row = ImportedObject::written(
                self.version_id,
                self.key.to_string(),
                self.written.blob_size,
                self.etag.map(str::to_string),
            );
            let row_key = object_key(self.target.import_id, &self.written.backend_path);
            writes.push((IMPORTED_OBJECT_KEYSPACE, row_key, row.to_bytes()?.into()));
        }
        Ok(writes)
    }
}

/// Where the intent of a write to `path` goes. A backend without conditional writes moves a
/// write that must find its path free to its tagged path, so that path gets the intent too.
pub fn intent_keys(import_id: Ulid, path: &str, id: Ulid, if_not_exists: bool) -> Vec<Key> {
    let mut keys = vec![intent_key(import_id, path, id)];
    if if_not_exists && !path.ends_with(&format!("~{id}")) {
        keys.push(intent_key(import_id, &tagged_path(path, id), id));
    }
    keys
}

/// The intent rows of `keys`, for a write in a transaction.
pub fn intent_rows(
    keys: &[Key],
    intent: &WriteIntent,
) -> Result<Vec<(&'static str, Key, Value)>, ConversionError> {
    let value: Value = intent.to_bytes()?.into();
    let space = IMPORT_INTENT_KEYSPACE;
    Ok(keys
        .iter()
        .map(|key| (space, key.clone(), value.clone()))
        .collect())
}

/// Pins a plain object to the backend version it was written as.
pub fn version_row(written: &BackendLocation, version: &str) -> (&'static str, Key, Value) {
    let value = version.as_bytes().to_vec().into();
    (BACKEND_VERSION_KEYSPACE, version_key(written.ulid), value)
}

#[cfg(test)]
#[path = "plain_tests.rs"]
mod tests;
