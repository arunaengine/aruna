//! Rotates bucket keys or changes encryption mode, cipher or block keys, including decryption.
//! Stored copies move afterwards through the bucket's transition record.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::bucket::encryption::{
    FenceAnswer, fence_answer, fence_call, release_call, stage_page,
};
use crate::s3::bucket::key::abe::PrepareAbe;
use crate::s3::bucket::key::rows::{
    SettingsError, authority_keys, copy_targets, full_scan, group_bucket_key, parse_authority,
    uploads_open,
};
use crate::s3::object::put::abe::keyed;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::SharedSecret;
use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BUCKET_CREATION_KEYSPACE, BUCKET_HOLDER_KEYSPACE, BUCKET_KEY_KEYSPACE,
    GROUP_ENCRYPTED_KEYSPACE, TABLE_BUCKET_KEYSPACE, TRANSITION_KEYSPACE, UPLOAD_KEYSPACE,
};
use aruna_core::node::vault::{VaultEntry, VaultPurpose};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{outside_answer, outside_call, values as row_values};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, incarnation};
use aruna_core::structs::storage::encryption::{
    BlockCipher, BlockKeys, BucketEncryption, BucketHolder, BucketKeyError, BucketKeyRecord,
    BucketKeyRef, EncryptionMode, SealedCopy, UnlockStatus,
};
use aruna_core::structs::storage::holders::{HolderReport, KeyLookup, resolve_holders};
use aruna_core::structs::storage::table_bucket::bucket_key;
use aruna_core::structs::storage::transition::EncryptionTransition;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use thiserror::Error;
use ulid::Ulid;

#[path = "rows.rs"]
mod rows;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeState {
    /// Reads the bucket incarnation outside the transaction for the `vault_locked` fence.
    ReadCreation,
    /// Waits for the file servers to fence stage admission of the bucket.
    FenceVault,
    ReadBucket,
    /// Reads the incarnation again in the transaction and looks for any plaintext stage.
    ReadIncarnation,
    CheckStages,
    CheckUploads,
    ReadKey,
    CheckUnlocked,
    ReadGrants,
    GenerateKey,
    PrepareAbe,
    SealCopies,
    ReadUnlocked,
    WriteRows,
    DeleteIndex,
    WriteVault,
}

/// The change a holder or admin asked for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyChange {
    /// A new key generation; archives get grants for it and lose the old ones.
    Rotate,
    /// New settings: another mode, `off`, or another cipher or block-key mode.
    Settings {
        mode: EncryptionMode,
        cipher: BlockCipher,
        block_keys: BlockKeys,
    },
}

#[derive(Debug, Error, PartialEq)]
pub enum ChangeError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Key(#[from] BucketKeyError),
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error(transparent)]
    Settings(#[from] SettingsError),
    #[error("the bucket does not encrypt; enable encryption instead")]
    NotEncrypted,
    #[error("the caller is no longer a group admin")]
    NotAdmin,
    #[error("the bucket already uses these settings")]
    Unchanged,
    #[error("the bucket has open multipart uploads")]
    OpenUploads,
    /// A `vault_locked` bucket keeps no plaintext file server stage on this node; a stage
    /// inventory that cannot be read keeps the change refused too.
    #[error("the bucket still has plaintext file server stages")]
    PlainStages,
    #[error("the key holders do not meet the recovery rule")]
    RecoveryUnmet,
    /// Replacing an unfinished transition would strand the copies it still has to move.
    #[error("the bucket's stored copies are still moving to a new encryption")]
    TransitionRunning,
    /// Query workers read table buckets on the server, which a vault locked bucket forbids.
    #[error("a table bucket cannot be vault locked")]
    TableBucket,
    #[error("unexpected event in state {state:?}: {received}")]
    InvalidStateEvent {
        state: ChangeState,
        received: &'static str,
    },
    #[error("the encryption change did not finish")]
    NotFinished,
}

impl From<IoError> for ChangeError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

type ChangeTurn = Result<Next<ChangeResult>, ChangeError>;

#[derive(Debug, PartialEq)]
pub struct ChangeInput {
    pub bucket: String,
    pub group_id: GroupId,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    /// The requesting user; they must hold the group admin role inside the transaction.
    pub caller: UserId,
    pub change: KeyChange,
    pub max_unlock_ms: Option<Option<u64>>,
    /// The storage generation the caller read; another one means a concurrent change.
    pub expected_generation: u64,
    /// Key directory answers for the holders of a new generation.
    pub lookups: BTreeMap<UserId, KeyLookup>,
    pub now_ms: u64,
}

#[derive(Debug, PartialEq)]
pub struct ChangeResult {
    pub settings: BucketEncryption,
    /// The transition that moves stored copies; none when no copy changes.
    pub transition: Option<EncryptionTransition>,
    /// The new generation and its key, handed on so the caller installs it.
    pub key: Option<(BucketKeyRecord, SharedSecret)>,
}

#[derive(Debug, PartialEq)]
pub struct ChangeEncryptionOperation {
    ids: IdMint,
    input: ChangeInput,
    state: ChangeState,
    abe: Option<PrepareAbe>,
    info: Option<BucketInfo>,
    admins: BTreeSet<UserId>,
    settings: BucketEncryption,
    active: Option<BucketKeyRecord>,
    grants: Vec<BucketHolder>,
    new_key: Option<(BucketKeyRecord, SharedSecret)>,
    /// The node vault copy this change writes.
    vault: Option<(Ulid, SharedSecret)>,
    result: Option<ChangeResult>,
    /// The file server fence of a change to `vault_locked` and the incarnation it covers.
    fence: Option<Ulid>,
    fenced_scope: Option<u128>,
    /// Set once the outcome went to the commit; an unknown commit keeps the fence closed.
    committing: bool,
    rolled_back: bool,
}

impl Operation for ChangeEncryptionOperation {
    type Output = ChangeResult;
    type Error = ChangeError;

    fn first(&mut self) -> ChangeTurn {
        // The table check and fence run before the transaction, which never waits on VFS.
        if self.locks_vault() {
            let read = outside_call(self.vault_reads());
            return self.call(ChangeState::ReadCreation, read);
        }
        self.read_authority()
    }

    fn next(&mut self, result: IoResult) -> ChangeTurn {
        match self.state {
            ChangeState::ReadCreation => self.creation_read(result),
            ChangeState::FenceVault => self.vault_fenced(result),
            ChangeState::ReadBucket => self.read_bucket(result.values()?),
            ChangeState::ReadIncarnation => self.read_stages(row_values::<2>(result)?),
            ChangeState::CheckStages => self.stages_read(&result.page()?.0),
            ChangeState::CheckUploads => self.check_uploads(&result.page()?.0),
            ChangeState::ReadKey => self.read_key(row_values::<2>(result)?),
            ChangeState::CheckUnlocked => match (result.event()?).into_blob() {
                Ok(BlobEvent::KeyStatus { generations }) => self.check_unlocked(&generations),
                Ok(other) => {
                    let other = Event::blob(other);
                    self.refused(other)
                }
                Err(other) => self.refused(other),
            },
            ChangeState::ReadGrants => self.grants_read(result.page()?.0),
            ChangeState::GenerateKey => match (result.event()?).into_blob() {
                Ok(BlobEvent::BucketKeyGenerated {
                    public_key,
                    private_key,
                }) => self.seal(public_key, private_key),
                Ok(other) => {
                    let other = Event::blob(other);
                    self.refused(other)
                }
                Err(other) => self.refused(other),
            },
            ChangeState::PrepareAbe => self.prepare_abe(result),
            ChangeState::SealCopies => match (result.event()?).into_blob() {
                Ok(BlobEvent::CopiesSealed { copies }) => self.copies_sealed(copies),
                Ok(other) => {
                    let other = Event::blob(other);
                    self.refused(other)
                }
                Err(other) => self.refused(other),
            },
            ChangeState::ReadUnlocked => match (result.event()?).into_blob() {
                Ok(BlobEvent::UnlockedKeyRead { key, private_key })
                    if self.settings.active_key() == Some(key) =>
                {
                    self.write_rows(Some(private_key), Vec::new())
                }
                Ok(other) => {
                    let other = Event::blob(other);
                    self.refused(other)
                }
                Err(other) => self.refused(other),
            },
            ChangeState::WriteRows => {
                result.done()?;
                self.delete_index()
            }
            ChangeState::DeleteIndex => {
                result.done()?;
                self.write_vault()
            }
            ChangeState::WriteVault => match result.event()? {
                Event::Storage(StorageEvent::WriteResult { .. }) => self.finish(),
                other => self.refused(other),
            },
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    /// A failed change keeps no key. Its fence opens again unless the commit outcome is unknown.
    fn abort(&mut self) -> Vec<IoCall> {
        self.new_key = None;
        self.vault = None;
        let keep_closed = self.committing && !self.rolled_back;
        let fence = self.fence.take();
        fence.map_or_else(Vec::new, |id| vec![release_call(id, keep_closed)])
    }

    fn rolled_back(&mut self) {
        self.rolled_back = true;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl ChangeEncryptionOperation {
    pub fn new(input: ChangeInput) -> Self {
        Self {
            ids: IdMint::default(),
            input,
            state: ChangeState::ReadBucket,
            abe: None,
            info: None,
            admins: BTreeSet::new(),
            settings: BucketEncryption::default(),
            active: None,
            grants: Vec::new(),
            new_key: None,
            vault: None,
            result: None,
            fence: None,
            fenced_scope: None,
            committing: false,
            rolled_back: false,
        }
    }

    /// A change into `vault_locked` fences file server stages; a rotation keeps its mode.
    fn locks_vault(&self) -> bool {
        matches!(
            self.input.change,
            KeyChange::Settings {
                mode: EncryptionMode::VaultLocked,
                ..
            }
        )
    }

    /// Reads the bucket incarnation and table registration for a change into `vault_locked`.
    fn vault_reads(&self) -> IoCall {
        let bucket: Key = self.input.bucket.as_bytes().to_vec().into();
        let table: Key = bucket_key(&self.input.bucket).into();
        IoCall::Read(vec![
            (BUCKET_CREATION_KEYSPACE, bucket),
            (TABLE_BUCKET_KEYSPACE, table),
        ])
    }

    /// The authority reads that open the change's transaction.
    fn read_authority(&mut self) -> ChangeTurn {
        let (realm_id, group_id) = (self.input.realm_id, self.input.group_id);
        let reads = authority_keys(&self.input.bucket, realm_id, group_id);
        self.call(ChangeState::ReadBucket, IoCall::Read(reads))
    }

    fn creation_read(&mut self, result: IoResult) -> ChangeTurn {
        let [creation, table] = row_values::<2>(outside_answer(result)?)?;
        if table.is_some() {
            return Err(ChangeError::TableBucket);
        }
        let incarnation = incarnation(creation.as_deref());
        self.fenced_scope = Some(incarnation);
        let scope =
            aruna_core::structs::storage::vfs::BucketScope::new(&self.input.bucket, incarnation);
        self.call(ChangeState::FenceVault, fence_call(scope))
    }

    fn vault_fenced(&mut self, result: IoResult) -> ChangeTurn {
        match fence_answer(result.event()?) {
            FenceAnswer::Held(fence_id) => self.fence = Some(fence_id),
            FenceAnswer::Unconfigured => {}
            FenceAnswer::Refused => return Err(ChangeError::PlainStages),
        }
        self.read_authority()
    }

    /// Reads one stage row of either kind in this transaction, so a stage admitted meanwhile
    /// conflicts. A recreated bucket or table registration refuses the change inside the txn.
    fn read_stages(&mut self, [creation, table]: [Option<Value>; 2]) -> ChangeTurn {
        if table.is_some() {
            return Err(ChangeError::TableBucket);
        }
        let incarnation = incarnation(creation.as_deref());
        if self
            .fenced_scope
            .is_some_and(|fenced| fenced != incarnation)
        {
            return Err(ChangeError::PlainStages);
        }
        let page = stage_page(&self.input.bucket, incarnation);
        let page = page.ok_or(ChangeError::PlainStages)?;
        self.call(ChangeState::CheckStages, page)
    }

    fn stages_read(&mut self, rows: &[(Key, Value)]) -> ChangeTurn {
        if !rows.is_empty() {
            return Err(ChangeError::PlainStages);
        }
        self.call(ChangeState::CheckUploads, full_scan(UPLOAD_KEYSPACE, None))
    }

    fn call(&mut self, state: ChangeState, call: IoCall) -> ChangeTurn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn refused(&self, received: Event) -> ChangeTurn {
        match received.into_blob() {
            Ok(BlobEvent::Error(error)) => Err(error.into()),
            Ok(other) => Err(ChangeError::InvalidStateEvent {
                state: self.state,
                received: other.label(),
            }),
            Err(other) => Err(ChangeError::InvalidStateEvent {
                state: self.state,
                received: other.label(),
            }),
        }
    }

    /// Mode and settings the change asks for.
    fn wanted(&self) -> (EncryptionMode, BlockCipher, BlockKeys) {
        match self.input.change {
            KeyChange::Rotate => (
                self.settings.mode,
                self.settings.cipher,
                self.settings.block_keys,
            ),
            KeyChange::Settings {
                mode,
                cipher,
                block_keys,
            } => (mode, cipher, block_keys),
        }
    }

    /// Rotation and leaving the node vault need a new generation; the vault copy of the old
    /// one is removed once no archive needs it.
    fn new_generation(&self) -> bool {
        let (mode, ..) = self.wanted();
        self.input.change == KeyChange::Rotate
            || (self.settings.mode == EncryptionMode::NodeManaged
                && mode == EncryptionMode::VaultLocked)
    }

    fn read_bucket(&mut self, values: Vec<Option<Value>>) -> ChangeTurn {
        let (realm_id, group_id) = (self.input.realm_id, self.input.group_id);
        let state = parse_authority(keyed(&values), realm_id, group_id)?;
        if !state.admins.contains(&self.input.caller) {
            return Err(ChangeError::NotAdmin);
        }
        if !state.settings.is_encrypted() {
            return Err(ChangeError::NotEncrypted);
        }
        if state.settings.storage_generation != self.input.expected_generation {
            return Err(BucketKeyError::StaleGeneration {
                requested: self.input.expected_generation,
                current: state.settings.storage_generation,
            }
            .into());
        }
        if self.input.max_unlock_ms == Some(Some(0)) {
            return Err(BucketKeyError::InvalidDuration.into());
        }
        self.admins = state.admins;
        self.info = Some(state.info);
        self.settings = state.settings;
        let wanted = self.wanted();
        if wanted.0 == EncryptionMode::NodeManaged
            && matches!(self.input.max_unlock_ms, Some(Some(_)))
        {
            return Err(BucketKeyError::ManagedLimit.into());
        }
        let current = (
            self.settings.mode,
            self.settings.cipher,
            self.settings.block_keys,
        );
        if self.input.change != KeyChange::Rotate && wanted == current {
            return Err(ChangeError::Unchanged);
        }
        if self.locks_vault() {
            return self.call(ChangeState::ReadIncarnation, self.vault_reads());
        }
        self.call(ChangeState::CheckUploads, full_scan(UPLOAD_KEYSPACE, None))
    }

    /// Writes that captured the old plan fail at publication on the storage generation; open
    /// multipart uploads would publish parts sealed for it, so they must finish first.
    fn check_uploads(&mut self, uploads: &[(Key, Value)]) -> ChangeTurn {
        if uploads_open(uploads, &self.input.bucket) {
            return Err(ChangeError::OpenUploads);
        }
        let Some(active) = self.settings.active_key() else {
            return Err(ChangeError::NotEncrypted);
        };
        let bucket: Key = self.input.bucket.as_bytes().to_vec().into();
        let reads = vec![
            (BUCKET_KEY_KEYSPACE, active.key().into()),
            (TRANSITION_KEYSPACE, bucket),
        ];
        self.call(ChangeState::ReadKey, IoCall::Read(reads))
    }

    fn read_key(&mut self, [record, transition]: [Option<Value>; 2]) -> ChangeTurn {
        let record = record.ok_or(ChangeError::NotFinished)?;
        let transition = transition.map(|row| EncryptionTransition::from_bytes(row.as_ref()));
        match transition.transpose() {
            Ok(Some(transition)) if transition.finished_at_ms.is_none() => {
                return Err(ChangeError::TransitionRunning);
            }
            Ok(_) => {}
            Err(error) => return Err(error.into()),
        }
        let record = BucketKeyRecord::from_bytes(record.as_ref())?;
        let (mode, ..) = self.wanted();
        let key = record.key;
        let leaves_vault = mode == EncryptionMode::NodeManaged && record.vault_entry.is_none();
        self.active = Some(record);
        if leaves_vault {
            // Leaving `vault_locked` needs the unlocked key for the node vault copy.
            let read = Effect::blob(BlobEffect::ReadUnlockedKey { key });
            return self.call(ChangeState::ReadUnlocked, read.into());
        }
        // Every other change moves archives that only the unlocked source key opens.
        let status = Effect::blob(BlobEffect::ReadKeyStatus {
            bucket_id: key.bucket_id,
        });
        self.call(ChangeState::CheckUnlocked, status.into())
    }

    fn check_unlocked(&mut self, generations: &[UnlockStatus]) -> ChangeTurn {
        let Some(key) = self.active.as_ref().map(|record| record.key) else {
            return Err(ChangeError::NotFinished);
        };
        if !generations
            .iter()
            .any(|status| status.key == key && status.active)
        {
            return Err(BucketKeyError::Locked(key.bucket_id).into());
        }
        if self.new_generation() {
            let prefix = key.bucket_id.to_bytes().to_vec().into();
            let scan = full_scan(BUCKET_HOLDER_KEYSPACE, Some(prefix));
            return self.call(ChangeState::ReadGrants, scan);
        }
        self.write_rows(None, Vec::new())
    }

    fn seal(&mut self, public_key: [u8; 32], private_key: SharedSecret) -> ChangeTurn {
        let (Some(active), Some(_info)) = (self.active.as_ref(), self.info.as_ref()) else {
            return Err(ChangeError::NotFinished);
        };
        let key = BucketKeyRef::new(active.key.bucket_id, active.key.generation + 1);
        let record_id = self.ids.mint(self.input.now_ms);
        let mut record = BucketKeyRecord::new(key, record_id, public_key, self.input.now_ms);
        let (mode, ..) = self.wanted();
        // A new `vault_locked` generation never enters the node vault.
        if mode == EncryptionMode::NodeManaged {
            record.vault_entry = Some(record_id);
        }
        self.new_key = Some((record, private_key.clone()));
        let mut abe = PrepareAbe::new(self.input.realm_id, self.input.node_id, key, private_key);
        let call = abe.first()?;
        self.abe = Some(abe);
        self.call(ChangeState::PrepareAbe, call)
    }

    fn prepare_abe(&mut self, result: IoResult) -> ChangeTurn {
        let abe = self.abe.as_mut().ok_or(ChangeError::NotFinished)?;
        if let Some(call) = abe.next::<ChangeError>(result)? {
            return Ok(Next::Call(call));
        }
        self.abe = None;
        let (record, private_key) = self.new_key.as_ref().ok_or(ChangeError::NotFinished)?;
        let (key, public_key, private_key) = (record.key, record.public_key, private_key.clone());
        let report = self.report(&[]);
        let holders = copy_targets(&report, &self.input.lookups);
        if holders.is_empty() {
            return self.write_rows(None, Vec::new());
        }
        let seal = BlobEffect::SealHolderCopies {
            key,
            public_key,
            private_key,
            realm_id: self.input.realm_id,
            node_id: self.input.node_id,
            holders,
        };
        self.call(ChangeState::SealCopies, Effect::blob(seal).into())
    }

    fn report(&self, copies: &[SealedCopy]) -> HolderReport {
        let creator = self.info.as_ref().map(|info| info.created_by);
        let (input, grants) = (&self.input, &self.grants);
        let creator = creator.unwrap_or_default();
        resolve_holders(creator, &self.admins, grants, &input.lookups, copies)
    }

    /// The new settings, key rows and transition, written in the change's transaction.
    fn write_rows(&mut self, secret: Option<SharedSecret>, copies: Vec<SealedCopy>) -> ChangeTurn {
        let writes = self.rows(secret, copies)?;
        self.call(ChangeState::WriteRows, IoCall::Write(writes))
    }

    /// A bucket turned `off` leaves the group index, so member grants no longer visit it.
    fn delete_index(&mut self) -> ChangeTurn {
        if self.wanted().0 != EncryptionMode::Off {
            return self.write_vault();
        }
        let key = group_bucket_key(self.input.group_id, &self.input.bucket);
        let delete = vec![(GROUP_ENCRYPTED_KEYSPACE, key)];
        self.call(ChangeState::DeleteIndex, IoCall::Delete(delete))
    }

    fn write_vault(&mut self) -> ChangeTurn {
        let Some((id, secret)) = self.vault.take() else {
            return self.finish();
        };
        let write = StorageEffect::VaultWrite {
            entry: VaultEntry::new(VaultPurpose::BucketKey, id),
            secret,
            txn_id: None,
        };
        self.call(ChangeState::WriteVault, Effect::Storage(write).into())
    }

    /// A change that moves copies wakes the transition worker once it committed, and the file
    /// server fence opens again once the commit is confirmed.
    fn finish(&mut self) -> ChangeTurn {
        let output = self.result.take().ok_or(ChangeError::NotFinished)?;
        let release = self.fence.map(|fence_id| release_call(fence_id, false));
        self.committing = true;
        if output.transition.is_none() && release.is_none() {
            return Ok(Next::Done(output));
        }
        let wake = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::MigrateCompression,
            after: Duration::ZERO,
        });
        let wake = output.transition.is_some().then(|| IoCall::from(wake));
        let calls = wake.into_iter().chain(release).collect();
        Ok(Next::Then { output, calls })
    }

    fn grants_read(&mut self, rows: Vec<(Key, Value)>) -> ChangeTurn {
        self.grants = rows
            .iter()
            .map(|(_, value)| BucketHolder::from_bytes(value.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        let generate = Effect::blob(BlobEffect::GenerateBucketKey);
        self.call(ChangeState::GenerateKey, generate.into())
    }

    fn copies_sealed(&mut self, copies: Vec<SealedCopy>) -> ChangeTurn {
        let wanted = self.new_key.as_ref().map(|(record, _)| record.key);
        if copies.iter().any(|copy| Some(copy.key) != wanted) {
            return Err(ChangeError::NotFinished);
        }
        self.write_rows(None, copies)
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
