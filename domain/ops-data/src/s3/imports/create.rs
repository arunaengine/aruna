//! Creates a backend import rule together with the bucket routing rule for its folder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::cron::parse_schedule;
use super::{ImportRuleError, validate_folder};
use crate::s3::bucket::storage_move::{check_movable, move_reads, move_record, move_rows};
use crate::s3::imports::folders::folders_overlap;
use crate::s3::object::put::abe::keyed;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, S3_BUCKET_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{StagedCall, outside_answer};
use aruna_core::structs::identity::group_delete::check_group_write;
use aruna_core::structs::storage::backend_import::{BackendImport, valid_pattern};
use aruna_core::structs::storage::backends::ImportRoot;
use aruna_core::structs::storage::blob::{BackendRef, BucketInfo};
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::format::{Compression, CompressionMigration};
use aruna_core::structs::storage::group_backend::{
    BUCKET_DELETING, BUCKET_STATE, GroupBackendKind, GroupStorage, MAX_KEY_LEN, path_bucket,
    valid_bucket,
};
use aruna_core::structs::storage::routing::{RoutingTarget, StorageRoutingRule};
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::backends::place::connect_bucket;
use aruna_ops_identity::groups::backends::{backend_key, record_writes};
use aruna_ops_identity::groups::fence::group_fence_key;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use ulid::Ulid;

const SCAN_PAGE: usize = 256;

/// Room a file needs below its folder: an id, its separator and one character.
const NAME_ROOM: usize = 28;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateImportInput {
    pub group_id: GroupId,
    pub created_by: UserId,
    pub backend_id: Ulid,
    pub backend_prefix: String,
    pub bucket: String,
    pub key_prefix: String,
    pub schedule: Option<String>,
    pub write_backend_id: Option<Ulid>,
    pub write_prefix: Option<String>,
    pub write_pattern: String,
    pub now: SystemTime,
    /// Also moves the bucket's stored copies under `key_prefix` to where the rule sends writes.
    pub move_existing: bool,
    /// This node's import roots, which tell whether a local folder may be written.
    pub import_roots: BTreeMap<String, ImportRoot>,
}

/// Checks the bucket, both backends and the group's other rules in one transaction, then
/// writes the rule and, when it is missing, the routing rule that sends the folder's
/// writes to the write backend.
#[derive(Debug, PartialEq)]
pub struct CreateImportOperation {
    now_ms: u64,
    ids: IdMint,
    input: CreateImportInput,
    state: CreateState,
    /// The bucket record with the added routing rule; `None` keeps the stored one.
    routed: Option<BucketInfo>,
    /// Rule buckets on storages without a bucket, still to check.
    pending: Vec<(Ulid, String)>,
    /// Checked rule buckets and whether Aruna created them.
    checked: Vec<(Ulid, String, bool)>,
    /// Both storage records as the transaction read them.
    backends: Vec<GroupStorage>,
    /// The move record committed with the rule when `move_existing` is set.
    moving: Option<CompressionMigration>,
    /// Runs in a caller's transaction, which the caller commits or aborts.
    nested: bool,
    /// Links a further provider bucket to a bucket that has 1:1 links.
    further: bool,
    rule: Option<BackendImport>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CreateState {
    Backends,
    /// The group's other rules, read before a provider bucket is created.
    Overlaps,
    Ensure,
    Read,
    Scan,
    Write,
}

type Turn = Result<Next<BackendImport>, ImportRuleError>;

impl Operation for CreateImportOperation {
    type Output = BackendImport;
    type Error = ImportRuleError;

    fn first(&mut self) -> Turn {
        self.validate()?;
        self.read_backends()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            CreateState::Backends => {
                let values = outside_answer(result)?.values()?;
                self.backends_read(keyed(&values))
            }
            CreateState::Overlaps => {
                let (rows, next) = outside_answer(result)?.page()?;
                self.scanned(rows, next)
            }
            CreateState::Ensure => self.ensured(result.event()?),
            CreateState::Read => self.checked(keyed(&result.values()?)),
            CreateState::Scan => {
                let (rows, next) = result.page()?;
                self.scanned(rows, next)
            }
            CreateState::Write => {
                result.done()?;
                self.written()
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl CreateImportOperation {
    pub fn new(input: CreateImportInput) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            input,
            state: CreateState::Backends,
            routed: None,
            pending: Vec::new(),
            checked: Vec::new(),
            backends: Vec::new(),
            moving: None,
            nested: false,
            further: false,
            rule: None,
        }
    }

    /// Writes the rule in the caller's transaction: the caller makes this operation's calls
    /// among its own and commits them.
    pub fn within(input: CreateImportInput) -> Self {
        Self {
            nested: true,
            ..Self::new(input)
        }
    }

    /// Takes a provider bucket the caller ensured before its transaction, so the rule never
    /// ensures it again and notes whether Aruna created it.
    pub fn bucket_ready(mut self, backend_id: Ulid, bucket: String, created: bool) -> Self {
        self.checked.push((backend_id, bucket, created));
        self
    }

    /// Lets the rule share its bucket with the bucket's other 1:1 links on the same storage. No
    /// rule of the group may use its provider bucket then.
    pub fn further_link(mut self) -> Self {
        self.further = true;
        self
    }

    /// A read before the transaction; a nested rule reads in its caller's transaction.
    fn staged(&self, call: IoCall) -> IoCall {
        match self.nested {
            true => call,
            false => StagedCall::Outside(call).into_call(),
        }
    }

    fn validate(&self) -> Result<(), ImportRuleError> {
        validate_folder("backend_prefix", &self.input.backend_prefix)?;
        validate_folder("key_prefix", &self.input.key_prefix)?;
        if let Some(prefix) = self.input.write_prefix.as_deref() {
            validate_folder("write_prefix", prefix)?;
        }
        if !valid_pattern(&self.input.write_pattern) {
            return Err(ImportRuleError::Invalid(
                "write_pattern needs {name} and may only use {dir}, {name} and {id}".to_string(),
            ));
        }
        if self.input.bucket.is_empty() {
            return Err(ImportRuleError::Invalid("bucket is required".to_string()));
        }
        if let Some(schedule) = self.input.schedule.as_deref() {
            parse_schedule(schedule)?;
        }
        Ok(())
    }

    fn record(&self, import_id: Ulid) -> BackendImport {
        BackendImport {
            import_id,
            group_id: self.input.group_id,
            backend_id: self.input.backend_id,
            backend_prefix: self.input.backend_prefix.clone(),
            bucket: self.input.bucket.clone(),
            key_prefix: self.input.key_prefix.clone(),
            schedule: self.input.schedule.clone(),
            created_by: self.input.created_by,
            created_at: self.input.now,
            updated_at: self.input.now,
            last_job: None,
            last_started_ms: None,
            write_backend_id: self.input.write_backend_id,
            write_prefix: self.input.write_prefix.clone(),
            write_pattern: self.input.write_pattern.clone(),
        }
    }

    fn read_backends(&mut self) -> Turn {
        self.state = CreateState::Backends;
        Ok(Next::Call(self.staged(IoCall::Read(self.reads()))))
    }

    /// Checks the bucket, the group and both folders before any provider bucket is created,
    /// then queues the rule buckets of storages without a bucket.
    fn backends_read(&mut self, values: Vec<(Key, Option<Value>)>) -> Turn {
        let (_, backend, write_backend) = self.verify(values)?;
        if read_only(&write_backend, &self.input.import_roots) {
            return Err(ImportRuleError::Invalid(
                "This local folder is read-only. Name a writable write_backend_id for new files."
                    .to_string(),
            ));
        }
        let folders = [
            (backend, self.input.backend_prefix.clone()),
            (write_backend, self.write_folder().to_string()),
        ];
        for (storage, folder) in folders {
            let ready = |bucket: &str| {
                let mut checked = self.checked.iter();
                checked.any(|(id, name, _)| (*id, name.as_str()) == (storage.backend_id, bucket))
            };
            if let Some(bucket) = check_folder(&storage, &folder)?
                && !self.pending.contains(&(storage.backend_id, bucket.clone()))
                && !ready(&bucket)
            {
                self.pending.push((storage.backend_id, bucket));
            }
        }
        if self.pending.is_empty() {
            return self.ensure_next();
        }
        self.state = CreateState::Overlaps;
        self.scan(None)
    }

    fn ensure_next(&mut self) -> Turn {
        let Some((backend_id, bucket)) = self.pending.first().cloned() else {
            return self.read();
        };
        self.state = CreateState::Ensure;
        let ensure = connect_bucket(BlobEffect::EnsureBucket {
            backend: BackendRef::Group(backend_id),
            bucket,
            unused: false,
        });
        Ok(Next::Call(ensure))
    }

    fn ensured(&mut self, event: Event) -> Turn {
        match event.into_blob() {
            Ok(BlobEvent::BucketReady { created, .. }) if !self.pending.is_empty() => {
                let (backend_id, bucket) = self.pending.remove(0);
                self.checked.push((backend_id, bucket, created));
                self.ensure_next()
            }
            Ok(BlobEvent::Error(error)) => Err(ImportRuleError::Invalid(error.reason())),
            _ => Err(ImportRuleError::Unexpected("Ensure")),
        }
    }

    /// The first read in the transaction, which opens it.
    fn read(&mut self) -> Turn {
        self.state = CreateState::Read;
        Ok(Next::Call(IoCall::Read(self.reads())))
    }

    /// The bucket, its encryption, both storages, the group fence and any move rows.
    fn reads(&self) -> Vec<(&'static str, Key)> {
        let bucket: Key = self.input.bucket.as_bytes().to_vec().into();
        let mut reads = vec![
            (S3_BUCKET_KEYSPACE, bucket.clone()),
            (BUCKET_ENCRYPTION_KEYSPACE, bucket),
            (STORAGE_BACKEND_KEYSPACE, backend_key(self.input.backend_id)),
            group_fence_key(self.input.group_id),
            (STORAGE_BACKEND_KEYSPACE, backend_key(self.write_backend())),
        ];
        if self.input.move_existing {
            reads.extend(move_reads(&self.input.bucket).into_iter().skip(2));
        }
        reads
    }

    /// The move of the folder's stored copies, from the transition and move rows read last.
    fn plan_move(
        &mut self,
        encryption: Option<&[u8]>,
        rows: Vec<(Key, Option<Value>)>,
    ) -> Result<(), ImportRuleError> {
        let Ok([transition, stored]) = <[_; 2]>::try_from(rows).map(|rows| rows.map(|(_, v)| v))
        else {
            return Err(ImportRuleError::Unexpected("Read"));
        };
        let stored = check_movable(encryption, transition.as_deref(), stored.as_deref())
            .map_err(|error| ImportRuleError::Invalid(error.to_string()))?;
        let now_ms = self
            .input
            .now
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let prefix = &self.input.key_prefix;
        let now_ms = now_ms.as_millis() as u64;
        match move_record(stored, Compression::Off, prefix, now_ms) {
            Ok(record) => self.moving = Some(record),
            Err(error) => return Err(ImportRuleError::Conflict(error.to_string())),
        }
        Ok(())
    }

    fn checked(&mut self, values: Vec<(Key, Option<Value>)>) -> Turn {
        let (routed, backend, write_backend) = self.verify(values)?;
        self.backends = vec![backend, write_backend];
        self.routed = routed;
        self.state = CreateState::Scan;
        self.scan(None)
    }

    /// Checks the rows of `reads`; gives the bucket record with the added routing rule, if
    /// any, and both storages.
    fn verify(
        &mut self,
        mut values: Vec<(Key, Option<Value>)>,
    ) -> Result<(Option<BucketInfo>, GroupStorage, GroupStorage), ImportRuleError> {
        let invalid = |reason: &str| Err(ImportRuleError::Invalid(reason.to_string()));
        let rows = values.split_off(values.len().min(5));
        if self.input.move_existing {
            self.plan_move(values.get(1).and_then(|(_, v)| v.as_deref()), rows)?;
        }
        let Ok(values) = <[_; 5]>::try_from(values) else {
            return Err(ImportRuleError::Unexpected("Read"));
        };
        let [bucket, encryption, backend, fence, write_backend] = values.map(|(_, value)| value);
        check_group_write(fence.as_deref())?;
        let bucket = match bucket
            .map(|value| BucketInfo::from_bytes(&value))
            .transpose()?
        {
            Some(bucket) if bucket.group_id == self.input.group_id => bucket,
            _ => return invalid("the bucket does not exist in this group on this node"),
        };
        if bucket.compression != Compression::Off {
            return invalid("a bucket with compression cannot import objects in place");
        }
        if BucketEncryption::from_row(encryption.as_deref())?.is_encrypted() {
            return invalid("an encrypted bucket cannot import objects in place");
        }
        let (backend, write_backend) = (self.owned(backend)?, self.owned(write_backend)?);
        check_folder(&backend, &self.input.backend_prefix)?;
        check_folder(&write_backend, self.write_folder())?;
        if backend.is_reserved(&self.input.backend_prefix) {
            return invalid("backend_prefix lies inside the folder Aruna writes to");
        }
        if write_backend.is_reserved(self.write_folder()) {
            return invalid("write_prefix lies inside the folder Aruna writes to");
        }
        Ok((self.route(bucket)?, backend, write_backend))
    }

    fn write_backend(&self) -> Ulid {
        self.input.write_backend_id.unwrap_or(self.input.backend_id)
    }

    fn write_folder(&self) -> &str {
        let prefix = self.input.write_prefix.as_deref();
        prefix.unwrap_or(&self.input.backend_prefix)
    }

    /// An enabled backend of this group.
    fn owned(&self, record: Option<Value>) -> Result<GroupStorage, ImportRuleError> {
        let invalid = |reason: &str| ImportRuleError::Invalid(reason.to_string());
        match record
            .map(|value| GroupStorage::from_bytes(&value))
            .transpose()?
        {
            Some(backend) if backend.group_id != self.input.group_id => {
                Err(invalid("the storage backend does not belong to this group"))
            }
            Some(backend) if backend.disabled => Err(invalid("the storage backend is disabled")),
            Some(backend) => Ok(backend),
            None => Err(invalid("the storage backend does not belong to this group")),
        }
    }

    /// Whether `rule` already uses the provider bucket of a further link.
    fn takes_bucket(&self, rule: &BackendImport) -> bool {
        let bucket = path_bucket(&self.input.backend_prefix).filter(|_| self.further);
        bucket.is_some_and(|bucket| rule.uses_bucket(self.input.backend_id, bucket))
    }

    /// Whether `rule` is a 1:1 link next to which a further one may stand.
    fn sibling_link(&self, rule: &BackendImport) -> bool {
        self.further && rule.backend_id == self.input.backend_id && rule.mapped_bucket().is_some()
    }

    /// Another rule must neither write where this one reads or writes, nor read where it writes,
    /// unless both write inside the folder they read: each then records its own files there.
    fn shares_folder(&self, rule: &BackendImport) -> bool {
        let (read, write) = (self.input.backend_id, self.write_backend());
        let prefix = self.input.backend_prefix.as_str();
        let reads_writes = |read: Ulid, prefix: &str, write: Ulid, folder: &str| {
            read == write && folder.starts_with(prefix)
        };
        let own = reads_writes(read, prefix, write, self.write_folder());
        let other = (rule.backend_id, rule.write_backend());
        if own && reads_writes(other.0, &rule.backend_prefix, other.1, rule.write_folder()) {
            return false;
        }
        (rule.write_backend() == write && folders_overlap(rule.write_folder(), self.write_folder()))
            || (rule.backend_id == write
                && folders_overlap(&rule.backend_prefix, self.write_folder()))
            || (rule.write_backend() == read && folders_overlap(rule.write_folder(), prefix))
    }

    /// The bucket with the folder's routing rule added, `None` when it has it already; an
    /// existing rule for the same folder must agree.
    fn route(&self, mut bucket: BucketInfo) -> Result<Option<BucketInfo>, ImportRuleError> {
        let target = RoutingTarget::Backend(BackendRef::Group(self.write_backend()));
        let existing = bucket
            .storage_routing
            .iter()
            .find(|rule| !rule.exact && rule.key_prefix == self.input.key_prefix);
        match existing {
            Some(rule) if rule.target == target => Ok(None),
            Some(_) => Err(ImportRuleError::Conflict(
                "a routing rule for this folder names another target".to_string(),
            )),
            None => {
                bucket.storage_routing.push(StorageRoutingRule {
                    key_prefix: self.input.key_prefix.clone(),
                    exact: false,
                    target,
                });
                Ok(Some(bucket))
            }
        }
    }

    /// Reads one page of the group's rules; the state says what follows the last page.
    fn scan(&mut self, start_after: Option<Key>) -> Turn {
        let page = IoCall::Page {
            space: BACKEND_IMPORT_KEYSPACE,
            prefix: self.input.group_id.to_bytes().to_vec().into(),
            after: start_after,
            limit: SCAN_PAGE,
        };
        match self.state {
            CreateState::Overlaps => Ok(Next::Call(self.staged(page))),
            _ => Ok(Next::Call(page)),
        }
    }

    fn scanned(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        for (_, value) in values {
            let rule = BackendImport::from_bytes(&value)?;
            if rule.bucket == self.input.bucket
                && folders_overlap(&rule.key_prefix, &self.input.key_prefix)
                && !self.sibling_link(&rule)
            {
                return Err(ImportRuleError::Conflict(format!(
                    "import {} already imports into this folder",
                    rule.import_id
                )));
            }
            if self.takes_bucket(&rule) || self.shares_folder(&rule) {
                return Err(ImportRuleError::Conflict(format!(
                    "import {} reads or writes the same backend folder",
                    rule.import_id
                )));
            }
        }
        match (next, self.state) {
            (Some(next), _) => self.scan(Some(next)),
            (None, CreateState::Overlaps) => self.ensure_next(),
            (None, _) => self.write(),
        }
    }

    fn write(&mut self) -> Turn {
        let id = self.ids.mint(self.now_ms);
        let record = self.record(id);
        let mut writes = vec![(
            BACKEND_IMPORT_KEYSPACE,
            record.key(),
            record.to_bytes()?.into(),
        )];
        if let Some(bucket) = self.routed.take() {
            writes.push((
                S3_BUCKET_KEYSPACE,
                self.input.bucket.as_bytes().to_vec().into(),
                bucket.to_bytes()?.into(),
            ));
        }
        writes.extend(self.noted_backends()?);
        if let Some(record) = self.moving.as_ref() {
            writes.extend(move_rows(&self.input.bucket, record)?);
        }
        self.rule = Some(record);
        self.state = CreateState::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A standalone rule that moves copies wakes the move once it committed.
    fn written(&mut self) -> Turn {
        let rule = self
            .rule
            .take()
            .ok_or(ImportRuleError::Unexpected("Write"))?;
        if self.nested || self.moving.is_none() {
            return Ok(Next::Done(rule));
        }
        let wake = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::MigrateCompression,
            after: Duration::ZERO,
        });
        Ok(Next::Then {
            output: rule,
            calls: vec![wake.into()],
        })
    }

    /// The storage records with the state of each checked bucket, for the bucket icons.
    fn noted_backends(&mut self) -> Result<Vec<(&'static str, Key, Value)>, ImportRuleError> {
        let mut backends = std::mem::take(&mut self.backends);
        backends.dedup_by_key(|record| record.backend_id);
        let mut writes = Vec::new();
        for mut record in backends {
            let states = self
                .checked
                .iter()
                .filter(|(backend_id, ..)| *backend_id == record.backend_id)
                .map(|(_, bucket, created)| {
                    // A bucket Aruna created stays its own when a later check finds it.
                    let state = match *created || record.bucket_state(bucket) == Some("created") {
                        true => "created",
                        false => "found",
                    };
                    (format!("{BUCKET_STATE}{bucket}"), state.to_string())
                })
                .collect::<Vec<_>>();
            if states.is_empty() {
                continue;
            }
            record.public_config.extend(states);
            record.updated_at = self.input.now;
            writes.extend(record_writes(&record)?);
        }
        Ok(writes)
    }
}

/// Whether `storage` is a local folder whose import root on this node allows no writes.
fn read_only(storage: &GroupStorage, roots: &BTreeMap<String, ImportRoot>) -> bool {
    let root = storage.public_config.get("root");
    let root = root.and_then(|name| roots.get(name));
    storage.kind == GroupBackendKind::Fs
        && !root.is_some_and(|root| root.writable && root.allows(storage.group_id))
}

/// A folder on a storage without a bucket starts with a bucket that never held the default
/// rule; no folder lies in Aruna's own folders or leaves no room for a file. Answers the
/// bucket to check.
fn check_folder(storage: &GroupStorage, folder: &str) -> Result<Option<String>, ImportRuleError> {
    let (bucket, rest) = match storage.splits() {
        true => match path_bucket(folder).filter(|bucket| valid_bucket(bucket)) {
            Some(bucket) => (Some(bucket), &folder[bucket.len() + 1..]),
            None => {
                return Err(ImportRuleError::Invalid(format!(
                    "On {} the folder starts with a bucket, like `lab-raw/`.",
                    storage.name
                )));
            }
        },
        false => (None, folder),
    };
    // A former default bucket may still hold Aruna's own files.
    if let Some(bucket) = bucket.filter(|bucket| storage.layout_buckets().contains(bucket)) {
        return Err(ImportRuleError::Conflict(format!(
            "Bucket `{bucket}` holds Aruna's files of a default rule. Pick another bucket."
        )));
    }
    if let Some(bucket) =
        bucket.filter(|bucket| storage.bucket_state(bucket) == Some(BUCKET_DELETING))
    {
        return Err(ImportRuleError::Conflict(format!(
            "Bucket `{bucket}` is still being removed. Try again in a minute."
        )));
    }
    if storage.is_reserved(folder) {
        return Err(ImportRuleError::Invalid(
            "The folder lies inside a folder Aruna uses for its own files.".to_string(),
        ));
    }
    // The storage root goes in front of every key, with a separator.
    let root = storage
        .public_config
        .get("root")
        .map_or("", |root| root.trim_matches('/'));
    let root = if root.is_empty() { 0 } else { root.len() + 1 };
    if root + rest.len() + NAME_ROOM > MAX_KEY_LEN {
        return Err(ImportRuleError::Invalid(
            "The folder is too long: paths on this storage are at most 1024 bytes.".to_string(),
        ));
    }
    Ok(bucket.map(str::to_string))
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
