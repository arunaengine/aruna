//! Creates an S3 access key and encrypted secret for a user, with path limits and an expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::Secret;
use aruna_core::credential_encryption::{
    CredentialEncryptionKey, EncryptedS3Secret, EncryptionError,
};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ACCESS_OWNER_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, S3_BUCKET_KEYSPACE, USER_ACCESS_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::permission_path::{RestrictionLimitError, validate_restriction_limits};
use aruna_core::rows::{PrefixPages, values};
use aruna_core::structs::identity::admin_audit::{AdminAuditAction, AdminAuditRecord};
use aruna_core::structs::identity::auth::{PathRestriction, SessionRef};
use aruna_core::structs::identity::group_delete::check_group_write;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, UserAccess};
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::key_audit::{AuditAction, AuditOutcome, BucketAuditRecord};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};
use thiserror::Error;

use super::index::{
    MAX_ACTIVE_CREDENTIALS, decode_index, encode_index, owner_key, token_deletes, token_pages,
};
use crate::s3::bucket::key::rows::{Row, audit_row};
use aruna_core::compute::{draw_secret, drawn_secret};
use aruna_ops_identity::groups::fence::group_fence_key;

pub const DEFAULT_CREDENTIAL_TTL: Duration = Duration::from_secs(24 * 60 * 60 * 365);
/// The letters and digits of a new access secret.
const ACCESS_SECRET_LEN: usize = 30;

#[derive(Debug, Error, PartialEq)]
pub enum CreateUserError {
    #[error(transparent)]
    GroupWrite(#[from] aruna_core::structs::identity::group_delete::GroupWriteError),
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    RestrictionLimit(#[from] RestrictionLimitError),
    #[error(transparent)]
    Encryption(#[from] EncryptionError),
    #[error("active credential limit reached")]
    LimitReached,
    #[error("credential owner index is inconsistent")]
    IndexInconsistent,
    #[error("User access creation failed")]
    CreateAccessFailed,
    #[error("bucket {0} does not exist")]
    NoSuchBucket(String),
    #[error("bucket {0} is not encrypted")]
    NotEncrypted(String),
    #[error("bucket {0} is not in the credential's group")]
    OtherGroup(String),
}

impl From<IoError> for CreateUserError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type CreateTurn = Result<Next<(String, Secret, UserAccess)>, CreateUserError>;

#[derive(Clone, Debug, PartialEq)]
pub struct CreateUserConfig {
    pub user_identity: UserId,
    pub group_id: GroupId,
    pub expiry: SystemTime,
    pub path_restrictions: Option<Vec<PathRestriction>>,
    pub issued_by: [u8; 32],
    /// The session of the caller; none for a credential the node makes itself.
    pub session: Option<SessionRef>,
}

/// Creates the credential, its owner index entry and audit rows in one transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateUserOperation {
    /// The key id is minted when the run starts.
    mint_key: bool,
    now_ms: u64,
    ids: IdMint,
    config: CreateUserConfig,
    key_id: String,
    encryption_key: CredentialEncryptionKey,
    pending_secret: Option<Secret>,
    access: Option<UserAccess>,
    step: CreateStep,
    /// The owner index as read, then the active credentials it will hold.
    index: BTreeSet<String>,
    replace: bool,
    tokens: Option<TokenPlan>,
    /// Deleted credentials whose token grants still go, and the pages of the current one.
    stale: Vec<String>,
    pages: Option<PrefixPages>,
    /// The administrator who issues this credential for another account, audited with it.
    issuer: Option<UserId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CreateStep {
    Secret,
    OwnerIndex,
    Credentials,
    DeleteStale,
    TokenPage,
    TokenDeletes,
    TokenBuckets,
    WriteCredentials,
}

impl Operation for CreateUserOperation {
    type Output = (String, Secret, UserAccess);
    type Error = CreateUserError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> CreateTurn {
        // Minted once, so a rerun after a conflict keeps the key id.
        if std::mem::take(&mut self.mint_key) {
            self.key_id = self.ids.mint(self.now_ms).to_string();
        }
        if let Some(restrictions) = self.config.path_restrictions.as_deref() {
            validate_restriction_limits(restrictions)?;
        }
        self.call(CreateStep::Secret, draw_secret(ACCESS_SECRET_LEN))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        match self.step {
            CreateStep::Secret => self.prepare(drawn_secret(result)?),
            CreateStep::OwnerIndex => self.index_read(values::<2>(result)?),
            CreateStep::Credentials => self.credentials_read(result.values()?),
            CreateStep::DeleteStale => {
                result.done()?;
                self.scan_tokens()
            }
            CreateStep::TokenPage => self.token_page(result),
            CreateStep::TokenDeletes => {
                result.done()?;
                self.tokens_deleted()
            }
            CreateStep::TokenBuckets => self.token_buckets_read(result.values()?),
            CreateStep::WriteCredentials => {
                result.done()?;
                self.finish()
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl CreateUserOperation {
    pub fn new(config: CreateUserConfig, encryption_key: CredentialEncryptionKey) -> Self {
        Self {
            mint_key: true,
            ..Self::new_with_key(config, String::new(), encryption_key)
        }
    }

    pub fn new_with_key(
        config: CreateUserConfig,
        key_id: String,
        encryption_key: CredentialEncryptionKey,
    ) -> Self {
        Self {
            config,
            key_id,
            mint_key: false,
            now_ms: 0,
            ids: IdMint::default(),
            encryption_key,
            pending_secret: None,
            access: None,
            step: CreateStep::Secret,
            index: BTreeSet::new(),
            replace: false,
            tokens: None,
            stale: Vec::new(),
            pages: None,
            issuer: None,
        }
    }

    /// Records the credential in the admin audit as issued by `actor`, in its transaction.
    pub fn with_issuer(mut self, actor: UserId) -> Self {
        self.issuer = Some(actor);
        self
    }

    /// Checks that each of `buckets` exists and encrypts, in the credential's transaction. The
    /// caller then opens key requests for the credential's token key.
    pub fn with_tokens(
        mut self,
        buckets: Vec<String>,
        origin: (RealmId, NodeId),
        now_ms: u64,
    ) -> Self {
        self.tokens = Some(TokenPlan {
            buckets,
            origin: Some(origin),
            now_ms,
            ..TokenPlan::default()
        });
        self
    }

    fn call(&mut self, step: CreateStep, call: IoCall) -> CreateTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn new_access(&self) -> Result<&UserAccess, CreateUserError> {
        (self.access.as_ref()).ok_or(CreateUserError::CreateAccessFailed)
    }

    /// Builds the credential and its one-time secret before any storage call.
    /// Encrypts the drawn secret into the new credential, then reads the owner's index.
    fn prepare(&mut self, drawn: Secret) -> CreateTurn {
        let access_key = UserAccess::build_access_key(&self.key_id)?;
        let mut access = UserAccess {
            access_key,
            user_identity: self.config.user_identity,
            group_id: self.config.group_id,
            secret: EncryptedS3Secret::empty(),
            expiry: self.config.expiry,
            path_restrictions: self.config.path_restrictions.clone(),
            issued_by: self.config.issued_by,
            revoked_at: None,
            session: self.config.session.clone(),
        };
        access.encrypt_secret(
            &self.encryption_key,
            drawn.expose(),
            aruna_core::id_mint::id_nonce(self.ids.mint(self.now_ms)),
        )?;
        self.pending_secret = Some(drawn);
        self.access = Some(access);
        let reads = vec![
            (ACCESS_OWNER_KEYSPACE, owner_key(self.config.user_identity)),
            group_fence_key(self.config.group_id),
        ];
        self.call(CreateStep::OwnerIndex, IoCall::Read(reads))
    }

    /// Reads every indexed credential, and the new key unless the index already names it.
    fn index_read(&mut self, [value, fence]: [Option<Value>; 2]) -> CreateTurn {
        check_group_write(fence.as_deref())?;
        self.index = decode_index(value.as_ref())?;
        let new_key = self.new_access()?.access_key.clone();
        self.replace = self.index.contains(&new_key);
        let mut reads: Vec<_> = (self.index.iter())
            .map(|key| (USER_ACCESS_KEYSPACE, key.as_bytes().into()))
            .collect();
        if !self.replace {
            reads.push((USER_ACCESS_KEYSPACE, new_key.as_bytes().into()));
        }
        self.call(CreateStep::Credentials, IoCall::Read(reads))
    }

    fn credentials_read(&mut self, read: Vec<Option<Value>>) -> CreateTurn {
        let replace = self.replace;
        if read.len() != self.index.len() + usize::from(!replace) {
            return Err(CreateUserError::IndexInconsistent);
        }
        let new_key = self.new_access()?.access_key.clone();
        let index = std::mem::take(&mut self.index);
        let mut read = read.into_iter();
        let now = SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms);
        let mut active = BTreeSet::new();
        let mut stale = Vec::new();
        for key in &index {
            let value = read.next().flatten();
            let value = value.ok_or(CreateUserError::IndexInconsistent)?;
            let access = UserAccess::from_bytes(value.as_ref())?;
            if access.user_identity != self.config.user_identity || access.access_key != *key {
                return Err(CreateUserError::IndexInconsistent);
            }
            let stale_record = access.is_revoked() || access.is_expired(now);
            if replace && access.access_key == new_key && !stale_record {
                return Err(CreateUserError::IndexInconsistent);
            }
            match stale_record {
                true => stale.push(access.access_key),
                false => {
                    active.insert(access.access_key);
                }
            }
        }
        // A fresh key that already has a record collides with another credential.
        if read.next().flatten().is_some() {
            return Err(CreateUserError::IndexInconsistent);
        }
        if active.len() >= MAX_ACTIVE_CREDENTIALS {
            return Err(CreateUserError::LimitReached);
        }
        active.insert(new_key);
        self.index = active;
        if stale.is_empty() {
            return self.read_token_buckets();
        }
        let deletes = (stale.iter())
            .map(|key| (USER_ACCESS_KEYSPACE, key.as_bytes().into()))
            .collect();
        self.stale = stale;
        self.call(CreateStep::DeleteStale, IoCall::Delete(deletes))
    }

    /// The token grants of each deleted credential go in the same transaction, a page at a time.
    fn scan_tokens(&mut self) -> CreateTurn {
        let Some(access_key) = self.stale.last() else {
            return self.read_token_buckets();
        };
        let pages = token_pages(access_key);
        let page = pages.call();
        self.pages = Some(pages);
        self.call(CreateStep::TokenPage, page)
    }

    fn token_page(&mut self, result: IoResult) -> CreateTurn {
        let pages = self
            .pages
            .as_mut()
            .ok_or(CreateUserError::CreateAccessFailed)?;
        let rows = pages.take(result)?;
        if rows.is_empty() {
            self.stale.pop();
            return self.scan_tokens();
        }
        let access_key = self
            .stale
            .last()
            .ok_or(CreateUserError::CreateAccessFailed)?;
        let deletes = token_deletes(access_key, rows)?;
        self.call(CreateStep::TokenDeletes, IoCall::Delete(deletes))
    }

    /// The last page of this credential leaves no cursor; the next credential follows.
    fn tokens_deleted(&mut self) -> CreateTurn {
        let pages = self
            .pages
            .as_ref()
            .ok_or(CreateUserError::CreateAccessFailed)?;
        if pages.done() {
            self.stale.pop();
            return self.scan_tokens();
        }
        let page = pages.call();
        self.call(CreateStep::TokenPage, page)
    }

    /// Reads each token bucket's record and settings in the credential's transaction.
    fn read_token_buckets(&mut self) -> CreateTurn {
        let Some(plan) = self.tokens.as_ref() else {
            return self.write_credentials();
        };
        let reads = (plan.buckets.iter())
            .flat_map(|bucket| {
                let key: Key = bucket.as_bytes().to_vec().into();
                [
                    (S3_BUCKET_KEYSPACE, key.clone()),
                    (BUCKET_ENCRYPTION_KEYSPACE, key),
                ]
            })
            .collect();
        self.call(CreateStep::TokenBuckets, IoCall::Read(reads))
    }

    /// Every bucket must exist and encrypt; then the credential is written.
    fn token_buckets_read(&mut self, read: Vec<Option<Value>>) -> CreateTurn {
        let caller = self.config.user_identity;
        let group = self.config.group_id;
        let access_key = self.new_access()?.access_key.clone();
        let plan = self
            .tokens
            .as_mut()
            .ok_or(CreateUserError::CreateAccessFailed)?;
        plan.check_buckets(read, caller, &access_key, (group, &mut self.ids))?;
        self.write_credentials()
    }

    fn write_credentials(&mut self) -> CreateTurn {
        let audit_id = self.issuer.map(|_| self.ids.mint(self.now_ms));
        let access = self.new_access()?;
        let mut writes = vec![
            (
                USER_ACCESS_KEYSPACE,
                access.access_key.as_bytes().into(),
                access.to_bytes()?.into(),
            ),
            (
                ACCESS_OWNER_KEYSPACE,
                owner_key(self.config.user_identity),
                encode_index(&self.index)?,
            ),
        ];
        if let (Some(actor), Some(audit_id)) = (self.issuer, audit_id) {
            let action = AdminAuditAction::ServiceCredentialIssued;
            let mut audit =
                AdminAuditRecord::new(audit_id, action, actor, self.config.user_identity);
            audit.group_id = Some(self.config.group_id);
            audit.session_id = Some(access.access_key.clone());
            writes.extend(audit.entries()?);
        }
        if let Some(plan) = self.tokens.as_mut() {
            writes.append(&mut plan.written);
        }
        self.call(CreateStep::WriteCredentials, IoCall::Write(writes))
    }

    fn finish(&mut self) -> CreateTurn {
        let access = self
            .access
            .take()
            .ok_or(CreateUserError::CreateAccessFailed)?;
        let secret = (self.pending_secret.take()).ok_or(CreateUserError::CreateAccessFailed)?;
        Ok(Next::Done((access.access_key.clone(), secret, access)))
    }
}

/// The encrypted buckets a new credential reads with its token, and the audit rows of each.
#[derive(Clone, Debug, Default, PartialEq)]
struct TokenPlan {
    buckets: Vec<String>,
    origin: Option<(RealmId, NodeId)>,
    now_ms: u64,
    written: Vec<Row>,
}

impl TokenPlan {
    /// Every bucket must exist in `group` and encrypt; each gets one audit entry.
    fn check_buckets(
        &mut self,
        values: Vec<Option<Value>>,
        caller: UserId,
        access_key: &str,
        (group, ids): (GroupId, &mut IdMint),
    ) -> Result<(), CreateUserError> {
        let (_, node_id) = self.origin.ok_or(CreateUserError::CreateAccessFailed)?;
        let mut values = values.into_iter();
        for bucket in &self.buckets {
            let (Some(info), Some(settings)) = (values.next(), values.next()) else {
                return Err(CreateUserError::CreateAccessFailed);
            };
            let Some(info) = info else {
                return Err(CreateUserError::NoSuchBucket(bucket.clone()));
            };
            if BucketInfo::from_bytes(&info)?.group_id != group {
                return Err(CreateUserError::OtherGroup(bucket.clone()));
            }
            let active = BucketEncryption::from_row(settings.as_deref())?.active_key();
            let key = active.ok_or_else(|| CreateUserError::NotEncrypted(bucket.clone()))?;
            let audit = BucketAuditRecord {
                event_id: ids.mint(self.now_ms),
                bucket_id: key.bucket_id,
                at_ms: self.now_ms,
                action: AuditAction::TokenCreated,
                actor: Some(caller),
                node_id,
                generation: Some(key.generation),
                session_id: None,
                intent_id: None,
                sequence: None,
                deadline_ms: None,
                reason: Some(format!("token for access key {access_key}")),
                outcome: AuditOutcome::Applied,
            };
            self.written.push(audit_row(&audit)?);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod pure_tests;
