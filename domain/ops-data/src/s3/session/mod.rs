//! Owns the shared S3 session helpers: access keys, index keys and secret encryption.
//! It also re-exports the create, get, list, refresh, revoke, touch and purge operations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod create;
pub mod get;
pub mod list;
pub mod purge;
pub mod refresh;
pub mod revoke;
pub mod touch;

use aruna_core::calls::IoError;
use aruna_core::compute::Secret;
use aruna_core::credential_encryption::{
    CredentialEncryptionKey, EncryptedS3Secret, EncryptionError,
};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::permission_path::{RestrictionLimitError, validate_restriction_limits};
use aruna_core::structs::identity::auth::{PathRestriction, SessionRef};
use aruna_core::structs::identity::s3_session::{S3Session, SESSION_ACCESS_PREFIX};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use ulid::Ulid;

pub const MAX_GROUP_SESSIONS: usize = 4;
pub const PURGE_BATCH: usize = 256;
const SIGNING_SECRET_LEN: usize = 30;
const SESSION_TOKEN_LEN: usize = 64;
/// The letters and digits one session draws: its signing secret, then its token.
const SESSION_SECRETS_LEN: usize = SIGNING_SECRET_LEN + SESSION_TOKEN_LEN;

#[derive(Debug, Error, PartialEq)]
pub enum S3SessionError {
    #[error(transparent)]
    GroupWrite(#[from] aruna_core::structs::identity::group_delete::GroupWriteError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Restriction(#[from] RestrictionLimitError),
    #[error(transparent)]
    Encryption(#[from] EncryptionError),
    #[error("session access key is invalid")]
    InvalidAccessKey,
    #[error("session expiry is invalid")]
    InvalidExpiry,
    #[error("session index is inconsistent")]
    IndexInconsistent,
    #[error("session not found")]
    NotFound,
    #[error("session token is invalid")]
    InvalidToken,
    #[error("session has expired")]
    Expired,
    #[error("session belongs to another issuer")]
    WrongIssuer,
    #[error("session belongs to another user")]
    WrongOwner,
    #[error("session belongs to another group")]
    WrongGroup,
    #[error("session is not in its refresh window")]
    TooEarly,
    #[error("refresh would not extend the session expiry")]
    NotExtended,
    #[error("session has not been used since it was issued")]
    Idle,
    #[error("session operation is not finished")]
    NotFinished,
    #[error("session operation failed")]
    Failed,
    #[error("state {state} expected {expected}, received {received}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        received: &'static str,
    },
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for S3SessionError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            other => Self::Io(other),
        }
    }
}

impl S3SessionError {
    fn expected(&self) -> bool {
        matches!(
            self,
            Self::InvalidAccessKey
                | Self::InvalidExpiry
                | Self::NotFound
                | Self::InvalidToken
                | Self::Expired
                | Self::WrongIssuer
                | Self::WrongOwner
                | Self::WrongGroup
                | Self::TooEarly
                | Self::NotExtended
                | Self::Idle
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct S3SessionCredentials {
    pub access_key_id: String,
    pub secret_access_key: Secret,
    pub session_token: Secret,
    pub session: S3Session,
}

pub fn owner_key(user_identity: UserId, group_id: GroupId) -> Key {
    aruna_ops_identity::owner_index::owner_key(user_identity, Some(group_id))
}

pub fn decode_index(value: Option<&ByteView>) -> Result<BTreeSet<String>, S3SessionError> {
    aruna_ops_identity::owner_index::decode_index(
        value,
        MAX_GROUP_SESSIONS,
        || S3SessionError::IndexInconsistent,
        |index| {
            if index
                .iter()
                .all(|access_key| S3Session::valid_access_key(access_key))
            {
                Ok(())
            } else {
                Err(S3SessionError::IndexInconsistent)
            }
        },
    )
}

fn encode_index(index: &BTreeSet<String>) -> Result<Value, S3SessionError> {
    aruna_ops_identity::owner_index::encode_index(
        index,
        MAX_GROUP_SESSIONS,
        || S3SessionError::IndexInconsistent,
        |index| {
            if index
                .iter()
                .all(|access_key| S3Session::valid_access_key(access_key))
            {
                Ok(())
            } else {
                Err(S3SessionError::IndexInconsistent)
            }
        },
    )
}

fn expiry_secs(expiry: SystemTime) -> Result<u64, S3SessionError> {
    expiry
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| S3SessionError::InvalidExpiry)
}

fn expiry_key(expiry: SystemTime, access_key: &str) -> Result<Key, S3SessionError> {
    if !S3Session::valid_access_key(access_key) {
        return Err(S3SessionError::InvalidAccessKey);
    }
    let mut key = Vec::with_capacity(8 + access_key.len());
    key.extend_from_slice(&expiry_secs(expiry)?.to_be_bytes());
    key.extend_from_slice(access_key.as_bytes());
    Ok(key.into())
}

fn expiry_parts(key: &[u8]) -> Option<(u64, String)> {
    let seconds = u64::from_be_bytes(key.get(..8)?.try_into().ok()?);
    let access_key = std::str::from_utf8(key.get(8..)?).ok()?.to_string();
    S3Session::valid_access_key(&access_key).then_some((seconds, access_key))
}

/// Issue order of a session: the time-ordered ULID in its access key, then expiry.
fn session_age(session: &S3Session) -> (u128, SystemTime) {
    let issued = session
        .access_key
        .strip_prefix(SESSION_ACCESS_PREFIX)
        .and_then(|key_id| key_id.parse::<Ulid>().ok())
        .map_or(0, u128::from);
    (issued, session.expiry)
}

/// The stored fields of a session that a new secret is drawn for.
struct NewSession {
    access_key: String,
    user_identity: UserId,
    group_id: GroupId,
    expiry: SystemTime,
    path_restrictions: Option<Vec<PathRestriction>>,
    issued_by: [u8; 32],
    session: Option<SessionRef>,
}

fn build_session(
    session: NewSession,
    encryption_key: &CredentialEncryptionKey,
    drawn: Secret,
    nonce: [u8; 24],
) -> Result<S3SessionCredentials, S3SessionError> {
    let NewSession {
        access_key,
        user_identity,
        group_id,
        expiry,
        path_restrictions,
        issued_by,
        session: login,
    } = session;
    if let Some(restrictions) = path_restrictions.as_deref() {
        validate_restriction_limits(restrictions)?;
    }
    if !S3Session::valid_access_key(&access_key) {
        return Err(S3SessionError::InvalidAccessKey);
    }
    let split = drawn.expose().split_at_checked(SIGNING_SECRET_LEN);
    let (signing, token) = split.ok_or(S3SessionError::Failed)?;
    let (secret_access_key, session_token) = (Secret::new(signing), Secret::new(token));
    let mut session = S3Session {
        access_key: access_key.clone(),
        user_identity,
        group_id,
        secret: EncryptedS3Secret::empty(),
        token_hash: S3Session::hash_token(session_token.expose()),
        expiry,
        path_restrictions,
        issued_by,
        last_used_at: None,
        previous: None,
        session: login,
    };
    session.encrypt_secret(encryption_key, secret_access_key.expose(), nonce)?;
    Ok(S3SessionCredentials {
        access_key_id: access_key,
        secret_access_key,
        session_token,
        session,
    })
}

#[cfg(test)]
mod tests;
