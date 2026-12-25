//! Temporary S3 session credential with its encrypted secret, expiry and path limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::credential_hash;
use crate::credential_encryption::{
    CredentialEncryptionKey, EncryptedS3Secret, EncryptionError, credential_aad,
};
use crate::errors::ConversionError;
use crate::structs::identity::auth::{PathRestriction, SessionRef};
use crate::structs::storage::blob::UserAccess;
use crate::types::GroupId;
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};
use ulid::Ulid;

pub const SESSION_MAX_TTL: Duration = Duration::from_secs(60 * 60);
pub const SESSION_REFRESH_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const SESSION_ACCESS_PREFIX: &str = "ASIA";

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct S3Session {
    pub access_key: String,
    pub user_identity: UserId,
    pub group_id: GroupId,
    pub secret: EncryptedS3Secret,
    pub token_hash: String,
    pub expiry: SystemTime,
    pub path_restrictions: Option<Vec<PathRestriction>>,
    pub issued_by: [u8; 32],
    pub last_used_at: Option<SystemTime>,
    /// The pair a refresh replaced, kept until its own expiry for requests signed before.
    pub previous: Option<PreviousCredential>,
    /// The login session that asked for this one, only its id and kind; kept behind the row.
    #[serde(skip)]
    pub session: Option<SessionRef>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct PreviousCredential {
    pub secret: EncryptedS3Secret,
    pub token_hash: String,
    pub expiry: SystemTime,
}

impl S3Session {
    pub fn build_access_key(key_id: &str) -> Result<String, ConversionError> {
        let key_id = key_id.parse::<Ulid>()?.to_string();
        Ok(format!("{SESSION_ACCESS_PREFIX}{key_id}"))
    }

    pub fn is_session_key(access_key: &str) -> bool {
        access_key.starts_with(SESSION_ACCESS_PREFIX)
    }

    pub fn valid_access_key(access_key: &str) -> bool {
        access_key
            .strip_prefix(SESSION_ACCESS_PREFIX)
            .and_then(|key_id| key_id.parse::<Ulid>().ok())
            .is_some_and(|key_id| format!("{SESSION_ACCESS_PREFIX}{key_id}") == access_key)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(SessionRef::append_to(self.session.as_ref(), self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        let (row, session) = SessionRef::split_from::<Self>(bytes)?;
        Ok(Self { session, ..row })
    }

    pub fn is_expired(&self, now: SystemTime) -> bool {
        self.expiry <= now
    }

    pub fn can_refresh(&self, now: SystemTime) -> bool {
        !self.is_expired(now)
            && self
                .expiry
                .duration_since(now)
                .is_ok_and(|remaining| remaining <= SESSION_REFRESH_WINDOW)
    }

    pub fn token_matches(&self, token_hash: &str, now: SystemTime) -> bool {
        self.token_hash == token_hash || self.previous_for(token_hash, now).is_some()
    }

    fn previous_for(&self, token_hash: &str, now: SystemTime) -> Option<&PreviousCredential> {
        self.previous
            .as_ref()
            .filter(|previous| previous.expiry > now && previous.token_hash == token_hash)
    }

    pub fn credential_aad(&self) -> Vec<u8> {
        self.aad_until(self.expiry)
    }

    /// The AAD of this session's identity with `expiry`, its current or its previous one.
    fn aad_until(&self, expiry: SystemTime) -> Vec<u8> {
        credential_aad(
            &self.access_key,
            self.user_identity,
            self.group_id,
            self.issued_by,
            expiry,
        )
    }

    pub fn encrypt_secret(
        &mut self,
        key: &CredentialEncryptionKey,
        plaintext: &str,
        nonce: [u8; 24],
    ) -> Result<(), EncryptionError> {
        self.secret = EncryptedS3Secret::encrypt(key, plaintext, &self.credential_aad(), nonce)?;
        Ok(())
    }

    pub fn open_secret(&self, key: &CredentialEncryptionKey) -> Result<String, EncryptionError> {
        self.secret.open(key, &self.credential_aad())
    }

    /// Opens the secret paired with `token_hash`: the previous one until it expires, else the current.
    pub fn open_secret_for(
        &self,
        key: &CredentialEncryptionKey,
        token_hash: Option<&str>,
        now: SystemTime,
    ) -> Result<String, EncryptionError> {
        let Some(previous) = token_hash.and_then(|hash| self.previous_for(hash, now)) else {
            return self.open_secret(key);
        };
        previous.secret.open(key, &self.aad_until(previous.expiry))
    }

    pub fn as_user_access(&self) -> UserAccess {
        UserAccess {
            access_key: self.access_key.clone(),
            user_identity: self.user_identity,
            group_id: self.group_id,
            secret: self.secret.clone(),
            expiry: self.expiry,
            path_restrictions: self.path_restrictions.clone(),
            issued_by: self.issued_by,
            revoked_at: None,
            session: self.session.clone(),
        }
    }

    pub fn hash_token(token: &str) -> String {
        credential_hash(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::structs::identity::realm::RealmId;

    fn session(expiry: SystemTime) -> S3Session {
        S3Session {
            access_key: S3Session::build_access_key("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            user_identity: UserId::local(
                Ulid::from_bytes([2u8; 16]),
                RealmId::from_bytes([1u8; 32]),
            ),
            group_id: Ulid::from_bytes([3u8; 16]),
            secret: EncryptedS3Secret::empty(),
            token_hash: S3Session::hash_token("token"),
            expiry,
            path_restrictions: None,
            issued_by: [4u8; 32],
            last_used_at: None,
            previous: None,
            session: None,
        }
    }

    #[test]
    fn key_namespace_distinct() {
        let key = S3Session::build_access_key("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        assert!(S3Session::is_session_key(&key));
        assert!(S3Session::valid_access_key(&key));
        assert!(!S3Session::is_session_key("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
    }

    #[test]
    fn refresh_at_boundary() {
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let session = session(start + SESSION_MAX_TTL);

        assert!(!session.can_refresh(start + Duration::from_secs(54 * 60 + 59)));
        assert!(session.can_refresh(start + Duration::from_secs(55 * 60)));
        assert!(!session.can_refresh(start + SESSION_MAX_TTL));
    }

    #[test]
    fn token_is_exact() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let session = session(SystemTime::UNIX_EPOCH + Duration::from_secs(2_000));
        assert!(session.token_matches(&S3Session::hash_token("token"), now));
        assert!(!session.token_matches(&S3Session::hash_token("Token"), now));
    }

    // The login session is kept behind the row, reaches the credential and is optional.
    #[test]
    fn login_follows_row() {
        use crate::structs::identity::auth::SessionKind;
        let plain = session(SystemTime::UNIX_EPOCH);
        let earlier = postcard::to_allocvec(&plain).unwrap();
        assert_eq!(plain.to_bytes().unwrap(), earlier);
        assert_eq!(S3Session::from_bytes(&earlier).unwrap(), plain);
        let login = SessionRef {
            sid: "assistant-session".to_string(),
            kind: SessionKind::Assistant,
            name: None,
            via: None,
        };
        let kept = S3Session {
            session: Some(login.clone()),
            ..plain
        };
        let stored = kept.to_bytes().unwrap();
        assert!(stored.starts_with(&earlier));
        let read = S3Session::from_bytes(&stored).unwrap();
        assert_eq!(read, kept);
        assert_eq!(read.as_user_access().session, Some(login));
    }

    #[test]
    fn previous_until_expiry() {
        let key = CredentialEncryptionKey::random();
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let mut old = session(start + SESSION_MAX_TTL);
        old.encrypt_secret(&key, "old-secret", [3; 24]).unwrap();
        let mut current = session(start + 2 * SESSION_MAX_TTL);
        current.token_hash = S3Session::hash_token("new-token");
        current.encrypt_secret(&key, "new-secret", [3; 24]).unwrap();
        current.previous = Some(PreviousCredential {
            secret: old.secret,
            token_hash: old.token_hash,
            expiry: old.expiry,
        });
        let old_token = S3Session::hash_token("token");
        let before = start + Duration::from_secs(59 * 60);

        assert!(current.token_matches(&old_token, before));
        assert_eq!(
            current.open_secret_for(&key, Some(&old_token), before),
            Ok("old-secret".to_string())
        );
        assert_eq!(
            current.open_secret_for(&key, Some(&S3Session::hash_token("new-token")), before),
            Ok("new-secret".to_string())
        );
        assert!(!current.token_matches(&old_token, start + SESSION_MAX_TTL));
        assert_eq!(
            current.open_secret_for(&key, Some(&old_token), start + SESSION_MAX_TTL),
            Ok("new-secret".to_string())
        );
    }
}
