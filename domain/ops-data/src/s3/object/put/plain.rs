//! Writes a version to its path in the tenant's folders under a backend import rule.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::fenced::{Fenced, FencedWrite};
use super::{PutObjectError, PutObjectOperation, PutObjectState, Turn};
use crate::s3::object::head::{HeadMatch, match_head, match_location};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BACKEND_VERSION_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    IMPORT_INTENT_KEYSPACE, IMPORTED_OBJECT_KEYSPACE,
};
use aruna_core::rows::read_row;
use aruna_core::structs::storage::backend_import::{
    ImportedObject, PlainPath, WriteIntent, WritePrecondition, import_key, intent_key, object_key,
    tagged_path, version_key,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobHeadKey, BlobVersion, CurrentVersionPointer, ResolvedBackend,
};
use aruna_core::structs::storage::distribution::hint::mint_version;
use aruna_core::structs::storage::routing::PlainTarget;
use aruna_core::types::{Key, Value};
use tracing::warn;
use ulid::Ulid;

/// The path a write takes, the backend it resolved to and the backend version it got.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct PlainWrite {
    pub(super) target: PlainTarget,
    resolved: ResolvedBackend,
    pub(super) version: Option<String>,
    pub(super) etag: Option<String>,
    /// The file at the path may be replaced: the rule recorded it for this key.
    owned: bool,
}

/// Rows an import commits with its version; the rule must still exist in that transaction.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ImportRows {
    import_id: Ulid,
    writes: Vec<(String, Key, Value)>,
    /// Values the transaction must still read, or the write fails with `HeadChanged`.
    guards: Vec<(String, Key, Option<Value>)>,
    /// Write intents the committed version makes obsolete.
    retired: Vec<Key>,
}

impl PutObjectOperation {
    /// A plain path only where routing sends the key to the rule's write backend, and only
    /// for raw bytes; an encrypting bucket keeps Aruna's own layout.
    pub(super) fn plain_target(&mut self, resolved: &ResolvedBackend) -> Option<PlainTarget> {
        let request = &self.config.request;
        let id = self
            .version_id
            .unwrap_or_else(|| mint_version(self.ids.mint(self.now_ms), self.set_hint));
        let target = self
            .config
            .routing
            .plain_target(&request.bucket, &request.key, id)
            .filter(|target| target.backend == resolved.backend)?;
        if self.seal_plan.is_some() {
            warn!(
                import_id = %target.import_id,
                bucket = %request.bucket,
                "Encrypting bucket keeps Aruna's layout for an import folder"
            );
            return None;
        }
        self.version_id = Some(id);
        Some(target)
    }

    /// Nothing at a tenant path is ever deleted, so the write counts as adopted from here on.
    /// A same-name write first looks at the path; no lock is held.
    pub(super) fn start_plain(&mut self, target: PlainTarget, resolved: ResolvedBackend) -> Turn {
        self.adopted = true;
        let owner = owner_call(&target);
        self.plain = Some(PlainWrite {
            // Only a record proves a mapped path the key's own.
            owned: owner.is_none() && !target.mapped,
            target,
            resolved,
            version: None,
            etag: None,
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

    fn continue_plain(&mut self) -> Turn {
        let plain = self
            .plain
            .as_ref()
            .ok_or(PutObjectError::InvalidOperationState)?;
        let (same_name, path) = (plain.target.same_name, plain.target.path.clone());
        let folder_create = self.create_only && path.ends_with('/');
        let owner = owner_call(&plain.target);
        if !same_name && !folder_create {
            return self.write_plain(path, false);
        }
        if folder_create {
            return self.stat_plain();
        }
        match owner {
            Some(read) => self.call(PutObjectState::ReadPlainOwner, read),
            None => self.stat_plain(),
        }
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

    pub(super) fn plain_owner(&mut self, value: Option<Value>) -> Turn {
        let owned = path_owned(value.as_deref(), &self.config.request.key);
        let owned = owned.map_err(PutObjectError::BlobWriteFailed)?;
        let plain = self.plain.as_mut();
        plain.ok_or(PutObjectError::InvalidOperationState)?.owned = owned;
        self.stat_plain()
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
            Ok(Fenced::Written | Fenced::RuleGone) => self.start_publish(),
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
        let space = IMPORT_INTENT_KEYSPACE.to_string();
        let deletes = (self.written_intent.iter()).map(|key| (space.clone(), key.clone()));
        let call = IoCall::Delete(deletes.collect());
        self.call(PutObjectState::DropIntent, call)
    }

    /// Rows committed with the version only while the import rule `import_id` exists.
    pub fn with_import_rows(mut self, import_id: Ulid, writes: Vec<(String, Key, Value)>) -> Self {
        let guards = Vec::new();
        self.import_rows = Some(ImportRows {
            import_id,
            writes,
            guards,
            retired: Vec::new(),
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
    fn retired_intents(&self) -> Vec<(String, Key)> {
        let rows = self
            .import_rows
            .iter()
            .flat_map(|rows| rows.retired.clone());
        let keys = rows.chain(self.written_intent.iter().cloned());
        keys.map(|key| (IMPORT_INTENT_KEYSPACE.to_string(), key))
            .collect()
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
    pub fn with_import_guards(mut self, guards: Vec<(String, Key, Option<Value>)>) -> Self {
        if let Some(rows) = self.import_rows.as_mut() {
            rows.guards = guards;
        }
        self
    }

    /// Values the version transaction reads with the rule: the import guards, and for a
    /// listed write the records other rules sharing the folder would keep of the written path.
    fn fence_guards(&self) -> Vec<(String, Key, Option<Value>)> {
        let mut guards = self
            .import_rows
            .as_ref()
            .map_or_else(Vec::new, |rows| rows.guards.clone());
        let plain = self.plain.as_ref().filter(|plain| plain.target.listed);
        if let (Some(plain), Some(written)) = (plain, self.get_written_location()) {
            let path = &written.backend_path;
            guards.extend(plain.target.shared.iter().map(|import_id| {
                let key = object_key(*import_id, path);
                (IMPORTED_OBJECT_KEYSPACE.to_string(), key, None)
            }));
        }
        guards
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
            let rule = (BACKEND_IMPORT_KEYSPACE.to_string(), key);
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
            let rows = rows.writes.iter();
            writes.extend(
                rows.filter(|(space, ..)| fresh || space != BACKEND_VERSION_KEYSPACE)
                    .cloned(),
            );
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
    pub fn writes(&self, rule_exists: bool) -> Result<Vec<(String, Key, Value)>, ConversionError> {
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
            writes.push((
                IMPORTED_OBJECT_KEYSPACE.to_string(),
                row_key,
                row.to_bytes()?.into(),
            ));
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
) -> Result<Vec<(String, Key, Value)>, ConversionError> {
    let value: Value = intent.to_bytes()?.into();
    let space = IMPORT_INTENT_KEYSPACE.to_string();
    Ok(keys
        .iter()
        .map(|key| (space.clone(), key.clone(), value.clone()))
        .collect())
}

/// Pins a plain object to the backend version it was written as.
pub fn version_row(written: &BackendLocation, version: &str) -> (String, Key, Value) {
    let value = version.as_bytes().to_vec().into();
    (
        BACKEND_VERSION_KEYSPACE.to_string(),
        version_key(written.ulid),
        value,
    )
}

#[cfg(test)]
mod tests {
    use super::super::{PutObjectConfig, PutObjectInput, PutObjectResult};
    use super::*;

    use crate::s3::object::delete::DeleteIfMatch;
    use crate::s3::object::put::test::{asked, event, read_spaces, values, written};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::keyspaces::{
        BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, DELETE_TRAIL_KEYSPACE,
    };
    use aruna_core::operation::Operation;
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::checksum::{HASH_BLAKE3, HASH_MD5};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::backend_import::{BackendImport, DEFAULT_PATTERN};
    use aruna_core::structs::storage::blob::{BackendRef, BlobCleanupWork};
    use aruna_core::structs::storage::format::{EncodingClass, StoredFormat, StoredLayout};
    use aruna_core::structs::storage::routing::{
        BackendCatalog, GroupRoutingInputs, RoutingSnapshot, RoutingTarget,
    };
    use aruna_core::user::id::UserId;
    use std::collections::{BTreeSet, HashMap};
    use std::time::SystemTime;

    fn backend_id() -> Ulid {
        Ulid::from_bytes([5u8; 16])
    }

    fn rule(import_id: Ulid, bucket: &str, key_prefix: &str, pattern: &str) -> BackendImport {
        BackendImport {
            import_id,
            group_id: Ulid::from_parts(2, 2),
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

    fn operation(pattern: &str) -> PutObjectOperation {
        let rule = rule(Ulid::from_bytes([4u8; 16]), "bucket", "in/", pattern);
        let catalog = BackendCatalog::new("default").with_backend("default", None);
        let routing = RoutingSnapshot::new(Ulid::from_parts(2, 2), catalog).with_group_inputs(
            GroupRoutingInputs {
                default_target: Some(RoutingTarget::Backend(BackendRef::Group(backend_id()))),
                backend_ids: BTreeSet::from([backend_id()]),
                imports: vec![rule],
                ..Default::default()
            },
        );
        let realm_id = RealmId::from_bytes([1u8; 32]);
        PutObjectOperation::new(PutObjectConfig {
            user_id: UserId::local(Ulid::from_parts(1, 1), realm_id),
            group_id: routing.group_id,
            realm_id,
            node_id: iroh::SecretKey::from_bytes(&[65; 32]).public(),
            request: PutObjectInput {
                bucket: "bucket".to_string(),
                key: "in/x/one.csv".to_string(),
                content_length: Some(3),
                body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(
                    &b"abc"[..],
                ))),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing,
        })
    }

    fn row(value: Option<Vec<u8>>) -> IoResult {
        values(vec![value.map(Into::into)])
    }

    fn fenced(result: Result<Fenced, StorageError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    /// Runs the gate reads of a bucket without policies, fence or encryption.
    fn begin(operation: &mut PutObjectOperation) -> Turn {
        operation.first().unwrap();
        operation.next(row(None)).unwrap();
        operation.next(row(None)).unwrap();
        operation.next(row(None))
    }

    /// Answers the stored intent and its sync; the write waits for both.
    fn past_intent(operation: &mut PutObjectOperation) -> Turn {
        assert_eq!(operation.state, PutObjectState::WriteIntent);
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))), "{turn:?}");
        operation.next(IoResult::Done)
    }

    fn written_at(path: String, ulid: Ulid) -> BackendLocation {
        BackendLocation {
            backend: BackendRef::Group(backend_id()),
            storage_class: None,
            root: String::new(),
            storage_bucket: String::new(),
            backend_path: path,
            ulid,
            format: StoredFormat::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 3,
            hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![7u8; 32])]),
        }
    }

    fn plain_write(turn: &Turn) -> &PlainPath {
        match asked(turn).as_blob() {
            Some(BlobEffect::WritePlain { plain, .. }) => plain,
            other => panic!("expected a plain write, got {other:?}"),
        }
    }

    #[test]
    fn mapped_needs_path() {
        let mapped = |key: &str| {
            let mut operation = operation("{dir}{name}");
            operation.config.routing.imports[0].key_prefix = String::new();
            operation.config.request.key = key.to_string();
            let turn = begin(&mut operation);
            (operation, turn)
        };
        let (mut operation, _) = mapped("data/a.csv");
        // The same-name write first looks at the exact key in the provider bucket.
        let turn = operation.next(row(None));
        let Some(BlobEffect::StatPlain { path, .. }) = asked(&turn).as_blob() else {
            panic!("expected a plain path, got {turn:?}")
        };
        assert_eq!(path, "raw/data/a.csv");
        // A folder key is written at its exact key, without looking first.
        let (mut operation, _) = mapped("reports/");
        let turn = past_intent(&mut operation);
        assert_eq!(plain_write(&turn).path, "raw/reports/");
        // Keys without a plain path are refused before any byte is written.
        for key in ["reports//a.csv", "reports//"] {
            let (_, turn) = mapped(key);
            assert_eq!(turn.err(), Some(PutObjectError::Unmapped), "{key}");
        }
    }

    /// The version transaction's records, after the scan of the rules that read the path
    /// finds `readers`.
    fn records(operation: &mut PutObjectOperation, readers: &[BackendImport]) -> Option<Turn> {
        let turn = operation.plain_records()?;
        let Ok(Next::Call(IoCall::Page { space, .. })) = &turn else {
            return Some(turn);
        };
        if space != BACKEND_IMPORT_KEYSPACE {
            return Some(turn);
        }
        let rows = readers
            .iter()
            .map(|rule| (rule.key(), rule.to_bytes().unwrap().into()))
            .collect();
        Some(operation.next(IoResult::Page { rows, next: None }))
    }

    /// Another rule that reads the folder, created after the write was routed.
    fn reader() -> BackendImport {
        rule(Ulid::from_parts(9, 9), "other", "", DEFAULT_PATTERN)
    }

    #[test]
    fn keeps_shared_path() {
        // Another rule of the folder recorded the written path: the version is refused.
        let mut put = operation(DEFAULT_PATTERN);
        begin(&mut put).unwrap();
        let id = put.version_id.unwrap();
        // The rule that reads the folder is found in the version transaction.
        let other = reader().import_id;
        let path = format!("raw/x/one.csv~{id}");
        put.written_location = Some(written_at(path.clone(), id));
        put.output = Some(written_at(path.clone(), id));
        let turn = records(&mut put, &[reader()]).unwrap();
        let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
            panic!("expected the fence read, got {turn:?}")
        };
        assert_eq!(reads[1].1, object_key(other, &path));
        let turn = put.import_rule_read(vec![Some(vec![1].into()), Some(vec![1].into())]);
        assert_eq!(
            turn.err(),
            Some(PutObjectError::BlobWriteFailed(BlobError::PathTaken))
        );
    }

    #[test]
    fn orders_intent_acks() {
        // The write waits for the stored intent and then its sync, each answered once.
        let mut operation = operation(DEFAULT_PATTERN);
        begin(&mut operation).unwrap();
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        assert_eq!(operation.state, PutObjectState::SyncIntent);
        let turn = operation.next(IoResult::Done);
        plain_write(&turn);
        assert_eq!(operation.state, PutObjectState::WriteBlob);
    }

    #[test]
    fn writes_unique_path() {
        let mut operation = operation(DEFAULT_PATTERN);
        let turn = begin(&mut operation);

        // The identity of the write is stored before any byte moves.
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let id = operation.version_id.expect("the path names the version");
        let path = format!("raw/x/one.csv~{id}");
        assert_eq!(
            operation.written_intent,
            [intent_key(Ulid::from_bytes([4u8; 16]), &path, id)],
            "a unique path gets one intent"
        );
        let turn = past_intent(&mut operation);
        let plain = plain_write(&turn);
        assert_eq!(plain.path, path);
        assert_eq!(plain.ulid, id);
        assert!(!plain.if_not_exists);

        // A failed write leaves the tenant path alone.
        let written = BlobEvent::PlainWritten {
            location: written_at(plain.path.clone(), id),
            version: None,
            etag: None,
        };
        operation.next(event(Event::blob(written))).unwrap();
        operation.state = PutObjectState::Error;
        assert!(operation.abort().is_empty());
    }

    #[test]
    fn guards_import_rows() {
        let guarded = |found: Option<Vec<u8>>| {
            let mut operation = operation(DEFAULT_PATTERN)
                .with_import_rows(Ulid::from_bytes([4u8; 16]), Vec::new())
                .with_import_guards(vec![(
                    IMPORTED_OBJECT_KEYSPACE.to_string(),
                    Key::from(vec![1u8]),
                    Some(Value::from(vec![2u8])),
                )]);
            let turn = records(&mut operation, &[]).expect("the guarded rule read");
            assert_eq!(read_spaces(&turn).len(), 2);
            let turn = operation
                .import_rule_read(vec![Some(Value::from(vec![0u8])), found.map(Value::from)]);
            (operation, turn)
        };
        // A row that changed since the import read it refuses the write.
        let (_, turn) = guarded(Some(vec![3u8]));
        assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
        let (_, turn) = guarded(None);
        assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
        let (kept, turn) = guarded(Some(vec![2u8]));
        assert_eq!(kept.rule_exists, Some(true));
        assert_ne!(turn.err(), Some(PutObjectError::HeadChanged));
    }

    #[test]
    fn checks_delete_trail() {
        use aruna_core::structs::storage::delete_audit::{BlobAuditKind, BlobAuditRecord};
        let id = Ulid::from_parts(1_000, 1);
        let checked = |kind: BlobAuditKind, head: bool| {
            let mut operation = operation(DEFAULT_PATTERN)
                .with_import_rows(Ulid::from_bytes([4u8; 16]), Vec::new())
                .with_trail_check(id);
            operation.rule_exists = Some(true);
            if head {
                operation.existing_pointer = Some(CurrentVersionPointer::new(Ulid::nil()));
            }
            // The trail is read in the version transaction, so a later delete conflicts. The
            // bucket's creation row comes first and names the incarnation.
            let turn = records(&mut operation, &[]).expect("the trail read");
            assert_eq!(
                read_spaces(&turn),
                [aruna_core::keyspaces::BUCKET_CREATION_KEYSPACE]
            );
            let turn = operation.next(row(None));
            let Ok(Next::Call(IoCall::Page { space, .. })) = turn else {
                panic!("expected one trail page, got {turn:?}")
            };
            assert_eq!(space, DELETE_TRAIL_KEYSPACE);
            let record = BlobAuditRecord {
                realm_id: RealmId::from_bytes([1; 32]),
                group_id: operation.config.group_id,
                node_id: iroh::SecretKey::from_bytes(&[65; 32]).public(),
                user_id: Default::default(),
                kind,
                bucket: operation.config.request.bucket.clone(),
                key: operation.config.request.key.clone(),
                version_id: Some(Ulid::nil()),
                occurred_at_ms: 2_000,
            };
            let rows = vec![(
                Key::from(vec![1u8]),
                Value::from(record.to_bytes().unwrap()),
            )];
            let turn = operation.next(IoResult::Page { rows, next: None });
            // The purges of the group are the second range, read in the same transaction.
            let Ok(Next::Call(IoCall::Page { prefix, .. })) = turn else {
                panic!("expected the purge range, got {turn:?}")
            };
            let purges = aruna_core::structs::storage::delete_audit::purge_prefix;
            let group = operation.config.group_id;
            assert_eq!(prefix, Key::from(purges(group, "bucket", 0)));
            operation.next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
        };
        let deleted = |turn: &Turn| matches!(turn, Err(PutObjectError::HistoryDeleted));
        // A key whose head was deleted on purpose gets no version back.
        assert!(deleted(&checked(BlobAuditKind::DeleteMarker, false)));
        // Below a current head older history may join.
        assert!(!deleted(&checked(BlobAuditKind::DeleteVersion, true)));
    }

    #[test]
    fn records_own_write() {
        let records = |rule: bool, deduplicated: bool| {
            let mut operation = operation("{dir}{name}");
            begin(&mut operation).unwrap();
            let id = operation.version_id.unwrap();
            let location = written_at("raw/x/one.csv".to_string(), id);
            operation.written_location = Some(location.clone());
            operation.output = Some(match deduplicated {
                // An identical earlier upload to the same name keeps its own location.
                true => written_at("raw/x/one.csv".to_string(), Ulid::from_parts(3, 3)),
                false => location,
            });
            let plain = operation.plain.as_mut().unwrap();
            (plain.version, plain.etag) = (Some("v1".to_string()), Some("\"e1\"".to_string()));

            // The import row needs the rule, read in the version transaction.
            let turn = records(&mut operation, &[]).expect("the rule read");
            assert_eq!(read_spaces(&turn), [BACKEND_IMPORT_KEYSPACE]);
            let turn = operation.next(row(rule.then(|| vec![0u8])));
            (id, written(&turn).to_vec())
        };

        let (id, writes) = records(true, false);
        let [
            (version_space, version_row, version),
            (row_space, row_key, row),
        ] = writes.as_slice()
        else {
            panic!("expected the backend version and the import row")
        };
        assert_eq!(version_space, BACKEND_VERSION_KEYSPACE);
        assert_eq!(*version_row, version_key(id));
        assert_eq!(version.as_ref(), b"v1");
        assert_eq!(row_space, IMPORTED_OBJECT_KEYSPACE);
        assert_eq!(
            *row_key,
            object_key(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv")
        );
        let row = ImportedObject::from_bytes(row).unwrap();
        assert_eq!(row.key.as_deref(), Some("in/x/one.csv"));
        assert_eq!(row.version_id, id);
        // The backend's ETag lets the first listing compare without reading the file.
        assert_eq!(row.etag.as_deref(), Some("\"e1\""));
        assert!(!row.unlisted());

        // Without the rule only the backend version is written; the version still commits.
        let (_, writes) = records(false, false);
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].0, BACKEND_VERSION_KEYSPACE);

        // A deduplicated version reads an older location; the written path still gets its row.
        let (_, writes) = records(true, true);
        let [(row_space, row_key, _)] = writes.as_slice() else {
            panic!("expected only the import row, got {writes:?}")
        };
        assert_eq!(row_space, IMPORTED_OBJECT_KEYSPACE);
        assert_eq!(
            *row_key,
            object_key(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv")
        );
    }

    #[test]
    fn retires_own_intent() {
        let mut put = operation("{dir}{name}");
        begin(&mut put).unwrap();
        let id = put.version_id.unwrap();
        let location = written_at("raw/x/one.csv".to_string(), id);
        put.written_location = Some(location.clone());
        put.output = Some(location);
        let keys = intent_keys(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv", id, true);
        put.written_intent = keys.clone();
        records(&mut put, &[]).unwrap().unwrap();
        put.next(row(Some(vec![0u8]))).unwrap();

        // The committed version makes its intent obsolete in the same transaction.
        let turn = put.next(IoResult::Done);
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("expected the intent delete, got {turn:?}")
        };
        // Both paths the write could have taken lose their intent.
        let space = IMPORT_INTENT_KEYSPACE.to_string();
        let expected: Vec<_> = keys.into_iter().map(|key| (space.clone(), key)).collect();
        assert_eq!(deletes, expected);
        let turn = put.next(IoResult::Done);
        assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");
    }

    #[test]
    fn fences_import_rows() {
        let import_id = Ulid::from_bytes([4u8; 16]);
        let row_written = (
            IMPORTED_OBJECT_KEYSPACE.to_string(),
            Key::from(vec![1u8]),
            Value::from(vec![2u8]),
        );
        let fenced = |exists: bool| {
            let mut operation =
                operation(DEFAULT_PATTERN).with_import_rows(import_id, vec![row_written.clone()]);
            let turn = records(&mut operation, &[]).expect("a rule read");
            let Ok(Next::Call(IoCall::Read(reads))) = turn else {
                panic!("expected the rule read, got {turn:?}")
            };
            assert_eq!(reads[0].0, BACKEND_IMPORT_KEYSPACE);
            assert_eq!(reads[0].1, import_key(Ulid::from_parts(2, 2), import_id));
            operation.next(row(exists.then(|| vec![0u8])))
        };

        let turn = fenced(true);
        assert_eq!(written(&turn), std::slice::from_ref(&row_written));
        // A removed rule refuses the version, so no row outlives it.
        assert_eq!(fenced(false).err(), Some(PutObjectError::ImportRemoved));
    }

    #[test]
    fn drops_deduplicated_version() {
        let version_written = (
            BACKEND_VERSION_KEYSPACE.to_string(),
            version_key(Ulid::from_parts(5, 5)),
            Value::from(b"v1".to_vec()),
        );
        let rows = |committed: Ulid| {
            let import_id = Ulid::from_bytes([4u8; 16]);
            let mut operation = operation(DEFAULT_PATTERN)
                .with_import_rows(import_id, vec![version_written.clone()]);
            operation.written_location =
                Some(written_at("raw/a.csv".to_string(), Ulid::from_parts(5, 5)));
            operation.output = Some(written_at("raw/a.csv".to_string(), committed));
            records(&mut operation, &[]).expect("a rule read").unwrap();
            operation.next(row(Some(vec![0u8])))
        };

        let turn = rows(Ulid::from_parts(5, 5));
        assert_eq!(written(&turn), std::slice::from_ref(&version_written));
        // Dedup keeps an older location, so the new one gets no version row.
        let turn = rows(Ulid::from_parts(6, 6));
        let mut versions = written(&turn).iter();
        assert!(versions.all(|(space, ..)| space != BACKEND_VERSION_KEYSPACE));
    }

    #[test]
    fn checks_expected_head() {
        let head = Ulid::from_parts(9, 9);
        let pointer = |id| {
            Some(
                CurrentVersionPointer::new_with_generation(id, 1)
                    .to_bytes()
                    .unwrap(),
            )
        };
        let lookup = |expected: Option<Ulid>, found: Option<Vec<u8>>| {
            let mut operation = operation(DEFAULT_PATTERN).with_expected_head(expected);
            operation.output = Some(written_at("raw/a.csv".to_string(), Ulid::from_parts(5, 5)));
            operation.state = PutObjectState::ReadObjectLookup;
            operation.next(IoResult::Values(vec![found.map(Into::into), None]))
        };

        assert_eq!(
            read_spaces(&lookup(Some(head), pointer(head))),
            [BLOB_VERSIONS_KEYSPACE]
        );
        assert!(matches!(
            lookup(None, None),
            Ok(Next::Call(IoCall::Write(_)))
        ));

        // A write or a delete marker since the caller looked keeps the key.
        for (expected, found) in [
            (Some(head), pointer(Ulid::from_parts(9, 10))),
            (None, pointer(head)),
            (Some(head), None),
        ] {
            let turn = lookup(expected, found);
            assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
        }
    }

    #[test]
    fn picks_same_name() {
        let id = Ulid::from_parts(7, 7);
        let path = "raw/a.csv";
        assert_eq!(
            same_name_path(path, id, false, false),
            (path.to_string(), true)
        );
        assert_eq!(
            same_name_path(path, id, false, true),
            (path.to_string(), true)
        );
        // A backend with versions keeps the replaced bytes, so the write overwrites.
        assert_eq!(
            same_name_path(path, id, true, true),
            (path.to_string(), false)
        );
        // Without versions the write goes next to the file, never over it.
        assert_eq!(
            same_name_path(path, id, true, false),
            (format!("raw/a.csv~{id}"), true)
        );
    }

    /// Runs the gates and the read of the rule's record at the path, answered with `row`.
    fn owner_answered(operation: &mut PutObjectOperation, owner: Option<&str>) -> Turn {
        let turn = begin(operation);
        assert_eq!(read_spaces(&turn), [IMPORTED_OBJECT_KEYSPACE]);
        let owner = owner.map(|key| {
            let id = Ulid::from_parts(8, 8);
            ImportedObject::written(id, key.to_string(), 3, None)
                .to_bytes()
                .unwrap()
        });
        operation.next(row(owner))
    }

    fn stat(exists: bool, version: Option<&str>) -> IoResult {
        let version = version.map(str::to_string);
        event(Event::blob(BlobEvent::PlainStat { exists, version }))
    }

    #[test]
    fn ignores_keyless_rows() {
        // An imported `raw/a.csv` maps to `in/a.csv`, yet `in/x/a.csv` can give the same path.
        let listed = aruna_core::structs::storage::backend_import::ExternalObject {
            key: "raw/a.csv".to_string(),
            size: 3,
            etag: None,
            modified_ms: None,
        };
        let row = ImportedObject::new(Ulid::from_parts(8, 8), &listed);
        assert_eq!(row.key, None);
        let row = row.to_bytes().unwrap();
        assert_eq!(path_owned(Some(&row), "in/x/a.csv"), Ok(false));
    }

    #[test]
    fn keeps_foreign_files() {
        // Only the file the rule recorded for this key is replaced on a backend with versions.
        let cases = [
            (Some("in/x/one.csv"), false),
            (Some("other/one.csv"), true),
            (None, true),
        ];
        for (owner, tagged) in cases {
            let mut operation = operation("{dir}{name}");
            owner_answered(&mut operation, owner).unwrap();
            let id = operation.version_id.unwrap();
            operation.next(stat(true, Some("v1"))).unwrap();
            let turn = past_intent(&mut operation);
            let plain = plain_write(&turn);
            let expected = match tagged {
                true => (format!("raw/x/one.csv~{id}"), true),
                false => ("raw/x/one.csv".to_string(), false),
            };
            assert_eq!(
                (plain.path.clone(), plain.if_not_exists),
                expected,
                "{owner:?}"
            );
        }
    }

    #[test]
    fn stats_same_name() {
        let mut operation = operation("{dir}{name}");
        let turn = owner_answered(&mut operation, None);
        let id = operation.version_id.unwrap();
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "raw/x/one.csv")
        );

        operation.next(stat(true, None)).unwrap();
        let turn = past_intent(&mut operation);
        let plain = plain_write(&turn);
        assert_eq!(plain.path, format!("raw/x/one.csv~{id}"));
        assert!(plain.if_not_exists);
    }

    #[test]
    fn guards_plain_create() {
        // An occupied exact path on a versioned backend is refused before any backend write.
        let mut occupied = operation("{dir}{name}").create_only();
        let turn = begin(&mut occupied);
        assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
        let turn = occupied.next(row(None));
        assert_eq!(read_spaces(&turn), [IMPORTED_OBJECT_KEYSPACE]);
        let owner =
            ImportedObject::written(Ulid::from_parts(8, 8), "in/x/one.csv".to_string(), 3, None)
                .to_bytes()
                .unwrap();
        occupied.next(row(Some(owner))).unwrap();
        assert_eq!(
            occupied.next(stat(true, Some("v1"))).err(),
            Some(PutObjectError::ObjectExists)
        );

        // A free exact path uses if_not_exists + exact so concurrent creation fails as ObjectExists.
        let mut free = operation("{dir}{name}").create_only();
        begin(&mut free).unwrap();
        free.next(row(None)).unwrap();
        free.next(row(None)).unwrap();
        free.next(stat(false, None)).unwrap();
        let turn = past_intent(&mut free);
        let plain = plain_write(&turn);
        assert_eq!(plain.path, "raw/x/one.csv");
        assert!(plain.if_not_exists);
        assert!(plain.exact);
    }

    #[test]
    fn recognizes_imported_create() {
        // When a concurrent import registered this create_only write's own version between
        // physical write and publication, publication recognizes its own verified bytes instead
        // of returning a false HTTP 412 ObjectExists.
        let mut own = operation("{dir}{name}").create_only();
        begin(&mut own).unwrap();
        let id = own.version_id.unwrap();
        let loc = written_at("raw/x/one.csv".to_string(), id);
        own.written_location = Some(loc.clone());
        own.output = Some(loc);
        own.new_blob = true;
        own.existing_pointer = Some(CurrentVersionPointer::new(id));
        let stored = BlobVersion::materialized(
            [7u8; 32],
            BackendRef::Group(backend_id()),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            UserId::default(),
            None,
        )
        .to_bytes()
        .unwrap();
        // Liveness sees the live head, defers create_only refusal for listed writes to ReadHistory.
        let turn = own.liveness_read(Some(Value::from(stored.clone())));
        assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
        let turn = own.next(row(Some(stored.clone())));
        assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");

        // A competing live head whose version differs from our own still fails with ObjectExists.
        let mut competing = operation("{dir}{name}").create_only();
        begin(&mut competing).unwrap();
        let id = competing.version_id.unwrap();
        let loc = written_at("raw/x/one.csv".to_string(), id);
        competing.written_location = Some(loc.clone());
        competing.output = Some(loc);
        competing.new_blob = true;
        competing.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(99, 99)));
        let turn = competing.liveness_read(Some(Value::from(stored)));
        assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
        assert_eq!(
            competing.next(row(None)).err(),
            Some(PutObjectError::ObjectExists)
        );
    }

    #[test]
    fn enforces_put_match() {
        // Pre-plain If-Match rejects an absent head before touching the backend.
        let mut missing =
            operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("deadbeef".into()));
        let turn = begin(&mut missing);
        assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
        assert_eq!(
            missing.next(row(None)).err(),
            Some(PutObjectError::PreconditionFailed)
        );

        // In-transaction If-Match rejects mismatched MD5 and accepts matching MD5.
        let mut loc = written_at("raw/x/one.csv".to_string(), Ulid::from_parts(5, 5));
        loc.hashes
            .insert(HASH_MD5.to_string(), vec![0xaa, 0xbb, 0xcc]);
        let version = BlobVersion::materialized(
            [7u8; 32],
            BackendRef::Group(backend_id()),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            UserId::default(),
            None,
        )
        .to_bytes()
        .unwrap();

        let mut bad =
            operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("112233".into()));
        begin(&mut bad).unwrap();
        let id = bad.version_id.unwrap();
        bad.output = Some(written_at("raw/x/one.csv".to_string(), id));
        bad.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(5, 5)));
        let turn = bad.liveness_read(Some(Value::from(version.clone())));
        assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
        let turn = bad.next(row(Some(loc.to_bytes().unwrap())));
        assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
        assert_eq!(
            bad.next(row(None)).err(),
            Some(PutObjectError::PreconditionFailed)
        );

        let mut good =
            operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("aabbcc".into()));
        begin(&mut good).unwrap();
        let id = good.version_id.unwrap();
        good.output = Some(written_at("raw/x/one.csv".to_string(), id));
        good.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(5, 5)));
        let turn = good.liveness_read(Some(Value::from(version)));
        assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
        let turn = good.next(row(Some(loc.to_bytes().unwrap())));
        assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
        let turn = good.next(row(None));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    }

    #[test]
    fn adopts_registered_version() {
        let found = |stored: Option<[u8; 32]>| {
            let mut put = operation("{dir}{name}");
            begin(&mut put).unwrap();
            let id = put.version_id.unwrap();
            put.output = Some(written_at("raw/x/one.csv".to_string(), id));
            put.new_blob = true;
            // The version is read in the transaction before the head moves.
            let turn = put.write_current_lookup(None);
            assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
            let version = stored.map(|hash| {
                let version = BlobVersion::materialized(
                    hash,
                    BackendRef::Group(backend_id()),
                    EncodingClass::Raw,
                    SystemTime::UNIX_EPOCH,
                    UserId::default(),
                    None,
                );
                version.to_bytes().unwrap()
            });
            let turn = put.next(row(version));
            (put, turn)
        };
        // Nothing registered yet: the delete trail is read, then the head moves as usual.
        let (mut put, _) = found(None);
        let turn = put.next(row(None));
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { ref space, .. })) if space == DELETE_TRAIL_KEYSPACE
        ));
        let page = || IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        put.next(page()).unwrap();
        let turn = put.next(page());
        assert_eq!(written(&turn)[1].0, BLOB_HEAD_KEYSPACE);
        // An import registered the same bytes first: no head move and no second charge.
        let (_, turn) = found(Some([7u8; 32]));
        assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");
        // Other bytes under the same version id are a conflict.
        let (_, turn) = found(Some([8u8; 32]));
        assert_eq!(turn.err(), Some(PutObjectError::VersionExists));
    }

    #[test]
    fn records_written_hash() {
        let mut operation = operation("{dir}{name}");
        owner_answered(&mut operation, None).unwrap();
        operation.next(stat(false, None)).unwrap();
        past_intent(&mut operation).unwrap();
        // A backend without conditional writes put the bytes at the tagged path instead.
        let id = operation.version_id.unwrap();
        let tagged = format!("raw/x/one.csv~{id}");
        let written = BlobEvent::PlainWritten {
            location: written_at(tagged.clone(), id),
            version: None,
            etag: None,
        };
        let turn = operation.next(event(Event::blob(written)));
        // The hash is stored with a read of the rule before the version transaction starts.
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, PutObjectState::WriteEvidence);
        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, PutObjectState::Publish);
    }

    #[test]
    fn stores_with_rule() {
        // A removed rule gets no intent: the fenced write stores nothing and fails the write.
        let mut operation = operation(DEFAULT_PATTERN);
        begin(&mut operation).unwrap();
        let turn = operation.next(fenced(Ok(Fenced::RuleGone)));
        assert!(operation.written_intent.is_empty());
        assert_eq!(turn.err(), Some(PutObjectError::ImportRemoved));
    }

    #[test]
    fn taken_path_fails() {
        let mut operation = operation("{dir}{name}");
        owner_answered(&mut operation, None).unwrap();
        operation.next(stat(false, None)).unwrap();
        past_intent(&mut operation).unwrap();

        // Another upload took the free path first; nothing at the path is deleted.
        let taken = Event::blob(BlobEvent::Error(BlobError::PathTaken));
        let turn = operation.next(event(taken));
        // The refused write moved no byte, so its intent goes first.
        let id = operation.version_id.unwrap();
        let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
            panic!("expected the intent delete, got {turn:?}")
        };
        // A free path may go to its tagged path on a backend without conditional writes.
        let keys = intent_keys(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv", id, true);
        assert_eq!(keys.len(), 2);
        let found: Vec<_> = deletes.iter().map(|(_, key)| key.clone()).collect();
        assert_eq!(found, keys);
        // The write fails as taken only once the delete is on disk.
        let turn = operation.next(IoResult::Done);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        let turn = operation.next(IoResult::Done);
        assert_eq!(
            turn.err(),
            Some(PutObjectError::BlobWriteFailed(BlobError::PathTaken))
        );
        // The tenant path is never rolled back.
        operation.state = PutObjectState::Error;
        assert!(operation.abort().is_empty());
    }

    /// A write whose provider version is known, at its tagged path, before its transaction.
    fn rewritten(hash: u8) -> PutObjectOperation {
        let mut operation = operation(DEFAULT_PATTERN);
        operation.version_id = Some(Ulid::from_parts(9, 1));
        let resolved = ResolvedBackend::new(BackendRef::Group(backend_id()), None);
        let target = operation.plain_target(&resolved).unwrap();
        operation.plain = Some(PlainWrite {
            target,
            resolved,
            version: Some("v2".to_string()),
            etag: None,
            owned: true,
        });
        let mut new = written_at("raw/x/one.csv~new".to_string(), Ulid::from_parts(5, 5));
        new.hashes.insert(HASH_BLAKE3.to_string(), vec![hash; 32]);
        operation.written_location = Some(new);
        operation
    }

    /// Answers the reads of the current version, whose file holds bytes with hash 7.
    fn current(operation: &mut PutObjectOperation, old: &BackendLocation) -> Turn {
        let turn = operation.start_hash_lookup();
        assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
        let head = CurrentVersionPointer::new(Ulid::from_parts(8, 1));
        operation.next(row(Some(head.to_bytes().unwrap()))).unwrap();
        let version = BlobVersion::materialized(
            [7; 32],
            BackendRef::Group(backend_id()),
            old.format.encoding(),
            SystemTime::UNIX_EPOCH,
            UserId::default(),
            None,
        );
        operation.next(row(Some(version.to_bytes().unwrap())))
    }

    #[test]
    fn reuses_same_file() {
        let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
        old.format.layout = StoredLayout::Plain(old.ulid);
        let mut operation = rewritten(7);
        let turn = current(&mut operation, &old);
        assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
        operation.next(row(Some(old.to_bytes().unwrap()))).unwrap();
        operation.next(row(Some(b"v1".to_vec()))).unwrap();
        // The older file's version is not being deleted, so it takes the new version.
        assert_eq!(operation.state, PutObjectState::ReadDedupClaim);
        operation.next(row(None)).unwrap();
        // The version reads the older file; the written one is released after the commit.
        assert_eq!(operation.output, Some(old.clone()));
        let (space, _, value) = operation
            .dedup_release(Ulid::from_bytes([9; 16]))
            .unwrap()
            .unwrap();
        assert_eq!(space, BLOB_CLEANUP_KEYSPACE);
        let work = BlobCleanupWork::from_bytes(&value).unwrap();
        let BlobCleanupWork::ReleaseRenamed {
            location,
            import_id,
            version_id,
            version,
        } = work
        else {
            panic!("expected a release, got {work:?}")
        };
        assert_eq!(location.backend_path, "raw/x/one.csv~new");
        assert_eq!(
            (import_id, version_id, version.as_str()),
            (Ulid::from_bytes([4u8; 16]), Ulid::from_parts(9, 1), "v2")
        );
    }

    #[test]
    fn keeps_other_bytes() {
        let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
        old.format.layout = StoredLayout::Plain(old.ulid);
        // Other bytes than the current version's go the usual way and release nothing.
        let mut operation = rewritten(8);
        let turn = current(&mut operation, &old);
        assert_eq!(operation.state, PutObjectState::CheckHashLookup, "{turn:?}");
        assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
        // Without a backend version the written file cannot go, so it is kept as well.
        let mut operation = rewritten(7);
        if let Some(plain) = operation.plain.as_mut() {
            plain.version = None;
        }
        operation.start_hash_lookup().unwrap();
        assert_eq!(operation.state, PutObjectState::CheckHashLookup);
    }

    #[test]
    fn reuses_older_version() {
        // A same-name re-upload on a versioned storage gives way to the older backend version.
        let reuse = |stored: &[u8]| {
            let mut old = written_at("raw/x/one.csv~new".to_string(), Ulid::from_parts(4, 4));
            old.format.layout = StoredLayout::Plain(old.ulid);
            let mut operation = rewritten(7);
            current(&mut operation, &old).unwrap();
            let turn = operation.next(row(Some(old.to_bytes().unwrap())));
            assert_eq!(read_spaces(&turn), [BACKEND_VERSION_KEYSPACE]);
            operation.next(row(Some(stored.to_vec()))).unwrap();
            if operation.state == PutObjectState::ReadDedupClaim {
                operation.next(row(None)).unwrap();
            }
            (operation, old)
        };
        let (operation, old) = reuse(b"v1");
        assert_eq!(operation.output, Some(old));
        assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_some());
        // The same backend version is the same file; nothing is released.
        let (operation, _) = reuse(b"v2");
        assert_eq!(operation.state, PutObjectState::CheckHashLookup);
        assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
    }

    #[test]
    fn skips_claimed_file() {
        // A backend version a release is deleting takes no new reader.
        let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
        old.format.layout = StoredLayout::Plain(old.ulid);
        let mut operation = rewritten(7);
        current(&mut operation, &old).unwrap();
        operation.next(row(Some(old.to_bytes().unwrap()))).unwrap();
        operation.next(row(Some(b"v1".to_vec()))).unwrap();
        operation.next(row(Some(Vec::new()))).unwrap();
        assert_eq!(operation.state, PutObjectState::CheckHashLookup);
        assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
    }

    #[test]
    fn marks_refused_intent() {
        let mut operation = operation(DEFAULT_PATTERN).with_if_match(
            aruna_core::structs::storage::backend_import::ObjectIfMatch::Strong("e1".to_string()),
        );
        let id = Ulid::from_parts(9, 1);
        operation.version_id = Some(id);
        let resolved = ResolvedBackend::new(BackendRef::Group(backend_id()), None);
        let target = operation.plain_target(&resolved).unwrap();
        let path = target.path.clone();
        operation.plain = Some(PlainWrite {
            target,
            resolved,
            version: None,
            etag: None,
            owned: false,
        });
        let intent = operation.plain_intent().unwrap();
        assert_eq!(
            intent.condition,
            WritePrecondition {
                create_only: false,
                if_match: Some(
                    aruna_core::structs::storage::backend_import::ObjectIfMatch::Strong(
                        "e1".to_string()
                    )
                ),
            }
        );
        assert!(!intent.refused);

        let mut written = written_at(path.clone(), id);
        written
            .hashes
            .insert(HASH_BLAKE3.to_string(), vec![7u8; 32]);
        operation.written_location = Some(written);
        operation.written_intent = vec![intent_key(Ulid::from_bytes([4u8; 16]), &path, id)];
        operation.state = PutObjectState::Publish;

        let refused = IoResult::Child(ChildOutcome::new(Err::<PutObjectResult, PutObjectError>(
            PutObjectError::PreconditionFailed,
        )));
        let turn = operation.next(refused);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, PutObjectState::MarkRefusedIntent);

        let turn = operation.next(fenced(Ok(Fenced::Written)));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
        assert_eq!(operation.state, PutObjectState::SyncRefusedIntent);

        let turn = operation.next(IoResult::Done);
        assert_eq!(turn.err(), Some(PutObjectError::PreconditionFailed));
    }
}
