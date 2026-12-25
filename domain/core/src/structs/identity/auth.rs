//! Permissions, roles, token claims and the auth context an authenticated request carries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::federation::MAX_NAME_LEN;
use crate::id::NodeId;
use crate::structs::identity::realm::RealmId;
use crate::types::RoleId;
use crate::user::id::UserId;
use core::fmt;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use ed25519_dalek::pkcs8::EncodePublicKey;
use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use ulid::Ulid;

pub fn oidc_subject_key(issuer: &str, subject_id: &str) -> Result<String, ConversionError> {
    use base64::Engine;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(crate::keys::oidc_subject_key(issuer, subject_id)))
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Permission {
    READ,
    WRITE,
    DENY,
}

impl fmt::Display for Permission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Permission::READ => "Read",
                Permission::WRITE => "Write",
                Permission::DENY => "Deny",
            }
        )
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct Role {
    pub role_id: RoleId,
    pub name: String,
    #[serde(serialize_with = "crate::ordered::map")]
    pub permissions: HashMap<String, Permission>,
    #[serde(serialize_with = "crate::ordered::set")]
    pub assigned_users: HashSet<UserId>,
}

impl Role {
    /// A role assigned to the realm's Everyone principal applies to every
    /// request in that realm, including anonymous ones. Encoding publicness as
    /// a member keeps stored auth documents readable without a migration.
    pub fn is_public(&self, realm_id: RealmId) -> bool {
        self.assigned_users.contains(&UserId::nil(realm_id))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TokenClaims {
    /// Subject: user identity in format `{user_ulid}@{realm_pubkey_base64}`.
    pub sub: String,
    /// Issuer: realm public key (base64-encoded).
    pub iss: String,
    /// Issued at: Unix timestamp in seconds.
    pub iat: u64,
    /// Expiration: Unix timestamp in seconds.
    pub exp: u64,
    /// JWT ID: unique token identifier (ULID string).
    pub jti: String,
    /// User session identifier (ULID string).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    /// User session kind.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_kind: Option<SessionKind>,
    /// Path restrictions: List of (path_pattern, permission) pairs acting as a whitelist
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restrictions: Option<Vec<PathRestriction>>,
    /// Issuer public key (base64-encoded).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issuer_pubkey: Option<String>,
    /// Delegation signature: Realm signature over issuer_pubkey
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegation_signature: Option<String>,
    /// Bounded display name of a federated session's user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The linked login of another realm a federated session of a local account came through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// Time of the primary login this token descends from; renewal keeps it, children lack it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_time: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    Portal,
    Assistant,
    Api,
    /// A session this realm issued for a user of another realm after a login handoff.
    Federated,
    /// A share link visit acting for the link's creator; never minted into a bearer token.
    Share,
}

impl fmt::Display for SessionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Portal => "portal",
            Self::Assistant => "assistant",
            Self::Api => "api",
            Self::Federated => "federated",
            Self::Share => "share",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRef {
    pub sid: String,
    pub kind: SessionKind,
    /// Display-only name of a federated user; never used for authorization.
    pub name: Option<String>,
    /// Linked login of another realm; login history and revocation only, never permissions.
    pub via: Option<UserId>,
}

impl SessionRef {
    /// Only the id and kind, which request policies read: a job or a run keeps no display name
    /// and no linked login.
    pub fn id_and_kind(&self) -> Self {
        Self {
            sid: self.sid.clone(),
            kind: self.kind,
            name: None,
            via: None,
        }
    }

    /// The bytes of `row` and behind them the session it was made in, if one is known.
    pub fn append_to<T: Serialize>(
        session: Option<&Self>,
        row: &T,
    ) -> Result<Vec<u8>, postcard::Error> {
        let mut bytes = postcard::to_allocvec(row)?;
        if let Some(session) = session {
            bytes.extend(postcard::to_allocvec(session)?);
        }
        Ok(bytes)
    }

    /// Splits what [`Self::append_to`] wrote. A row from before sessions were kept ends without
    /// one, so its session is unknown.
    pub fn split_from<T: DeserializeOwned>(
        bytes: &[u8],
    ) -> Result<(T, Option<Self>), postcard::Error> {
        let (row, rest) = postcard::take_from_bytes(bytes)?;
        let session = (!rest.is_empty()).then(|| postcard::from_bytes(rest));
        Ok((row, session.transpose()?))
    }
}

/// Path restriction for token scope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PathRestriction {
    /// Path pattern (supports * and ** wildcards).
    pub pattern: String,
    /// Permission level for this pattern.
    pub permission: Permission,
}

#[derive(Clone, PartialEq)]
pub enum NodeCapabilities {
    // This may seem redundant, but because we need both representations both
    // and need both on (nearly) every request, this mitigates unneeded conversions
    Management {
        /// ed25519-dalek representation
        realm_signing_key: SigningKey,
        /// pkcs8_pem bytes representation
        realm_verifying_key: [u8; 113],
        realm_encoding_key: [u8; 168],
    },
    Server {
        /// ed25519-dalek representation
        issuer_signing_key: SigningKey,
        /// pkcs8_pem bytes representation
        issuer_verifying_key: [u8; 113],
        issuer_encoding_key: [u8; 168],

        /// pkcs8_pem bytes representation
        realm_verifying_key: [u8; 113],
        /// Realm signature over issuer_pubkey
        delegation_signature: String,
    },
    /// Owner-bound device: it verifies realm signatures but holds no realm
    /// signing key and no issuer delegation.
    User { realm_verifying_key: [u8; 113] },
}

impl NodeCapabilities {
    pub fn management_node(realm_signing_key: SigningKey) -> Result<Self, ConversionError> {
        let privkey = realm_signing_key.to_pkcs8_pem(LineEnding::default())?;
        let pubkey = realm_signing_key
            .verifying_key()
            .to_public_key_pem(LineEnding::default())?;
        let realm_verifying_key = pubkey.as_bytes().try_into()?;
        let realm_encoding_key = privkey.as_bytes().try_into()?;
        Ok(NodeCapabilities::Management {
            realm_signing_key,
            realm_verifying_key,
            realm_encoding_key,
        })
    }
    pub fn server_node(
        issuer_signing_key: SigningKey,
        realm_id: RealmId,
        delegation_signature: String,
    ) -> Result<Self, ConversionError> {
        let privkey = issuer_signing_key.to_pkcs8_pem(LineEnding::default())?;
        let pubkey = issuer_signing_key
            .verifying_key()
            .to_public_key_pem(LineEnding::default())?;
        let issuer_verifying_key = pubkey.as_bytes().try_into()?;
        let issuer_encoding_key = privkey.as_bytes().try_into()?;
        let realm_verifying_key = realm_id.pkcs8_pem_bytes()?;
        Ok(NodeCapabilities::Server {
            issuer_signing_key,
            issuer_verifying_key,
            issuer_encoding_key,
            delegation_signature,
            realm_verifying_key,
        })
    }
    pub fn user_node(realm_id: RealmId) -> Result<Self, ConversionError> {
        let realm_verifying_key = realm_id.pkcs8_pem_bytes()?;
        Ok(NodeCapabilities::User {
            realm_verifying_key,
        })
    }
}

/// Names the variant only: the encoding keys are private key PEM.
impl fmt::Debug for NodeCapabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Management { .. } => "NodeCapabilities::Management",
            Self::Server { .. } => "NodeCapabilities::Server",
            Self::User { .. } => "NodeCapabilities::User",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthContext {
    pub user_id: UserId,
    pub realm_id: RealmId,
    pub path_restrictions: Option<Vec<PathRestriction>>,
    pub session: Option<SessionRef>,
}

impl AuthContext {
    /// The context of `user_id` acting in `realm_id`, without path restrictions or a session.
    pub fn new(user_id: UserId, realm_id: RealmId) -> Self {
        Self {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    /// A user of another realm, or a session opened through a login of another realm.
    pub fn federated(&self) -> bool {
        self.user_id.realm_id != self.realm_id
            || self
                .session
                .as_ref()
                .is_some_and(|session| session.kind == SessionKind::Federated)
    }

    /// The Everyone principal: unauthenticated requests are permission-checked
    /// as the nil user, so exactly the roles that assign the realm-scoped
    /// `UserId::nil` (public roles, `Role::is_public`) grant them access.
    pub fn anonymous(realm_id: RealmId) -> Self {
        Self {
            user_id: UserId::nil(realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        }
    }
}

impl TryFrom<TokenClaims> for AuthContext {
    type Error = ConversionError;

    fn try_from(value: TokenClaims) -> Result<Self, Self::Error> {
        let user_id = UserId::from_string(&value.sub)?;
        let realm_id = RealmId::from_base64(&value.iss)?;
        // Only a federated session names a user of another realm than its issuer.
        let federated = value.session_kind == Some(SessionKind::Federated);
        if user_id.realm_id != realm_id && !federated {
            return Err(ConversionError::InvalidUserId);
        }
        let name = match value.name {
            Some(name) if !federated || name.chars().count() > MAX_NAME_LEN => {
                return Err(ConversionError::InvalidSessionClaim);
            }
            name => name,
        };
        // A linked login names a local account and the foreign login it came through.
        let via = value.via.as_deref().map(UserId::from_string).transpose()?;
        if via.is_some_and(|via| {
            !federated || via.realm_id == realm_id || via.is_nil() || user_id.realm_id != realm_id
        }) {
            return Err(ConversionError::InvalidSessionClaim);
        }
        let path_restrictions = value.restrictions;
        let session = match (value.sid, value.session_kind) {
            (Some(sid), Some(kind)) => {
                Ulid::from_string(&sid)?;
                Some(SessionRef {
                    sid,
                    kind,
                    name,
                    via,
                })
            }
            (None, None) => None,
            _ => return Err(ConversionError::InvalidSessionClaim),
        };

        Ok(Self {
            user_id,
            realm_id,
            path_restrictions,
            session,
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct Actor {
    pub node_id: NodeId,
    pub user_id: UserId,
    pub realm_id: RealmId,
}

/// The actor's own unrestricted context, as an operation it runs checks permissions with.
impl From<&Actor> for AuthContext {
    fn from(actor: &Actor) -> Self {
        Self {
            user_id: actor.user_id,
            realm_id: actor.realm_id,
            path_restrictions: None,
            session: None,
        }
    }
}

impl TryFrom<&[u8]> for Actor {
    type Error = ConversionError;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Ok(postcard::from_bytes(value)?)
    }
}

impl TryFrom<&Actor> for Vec<u8> {
    type Error = ConversionError;

    fn try_from(value: &Actor) -> Result<Self, Self::Error> {
        Ok(postcard::to_allocvec(value)?)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AuthContext, NodeCapabilities, PathRestriction, Permission, SessionKind, TokenClaims,
        oidc_subject_key,
    };
    use crate::structs::identity::realm::RealmId;
    use crate::user::id::UserId;
    use ulid::Ulid;

    #[test]
    fn capabilities_hide_keys() {
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let realm_id = RealmId::from_bytes(key.verifying_key().to_bytes());
        let management = NodeCapabilities::management_node(key.clone()).unwrap();
        let server = NodeCapabilities::server_node(key, realm_id, "proof".to_string()).unwrap();
        let NodeCapabilities::Management {
            realm_encoding_key, ..
        } = &management
        else {
            panic!("expected management capabilities");
        };
        let NodeCapabilities::Server {
            issuer_encoding_key,
            ..
        } = &server
        else {
            panic!("expected server capabilities");
        };
        assert!(!format!("{management:?}").contains(&format!("{realm_encoding_key:?}")));
        assert!(!format!("{server:?}").contains(&format!("{issuer_encoding_key:?}")));
    }

    #[test]
    fn hashes_oidc_subject() {
        // The storage key must not leak the issuer or subject and must be stable.
        let key = oidc_subject_key("https://issuer.example", "subject-1").unwrap();
        assert!(!key.contains("issuer.example"));
        assert!(!key.contains("subject-1"));
        assert_eq!(
            key,
            oidc_subject_key("https://issuer.example", "subject-1").unwrap()
        );
    }

    #[test]
    fn avoids_key_collisions() {
        let first = oidc_subject_key("a:b", "c");
        let second = oidc_subject_key("a", "b:c");

        assert_ne!(first, second);
    }

    #[test]
    fn preserves_path_restrictions() {
        let realm_id = RealmId::from_bytes([7u8; 32]);
        let user_id = UserId::new(Ulid::from_bytes([9u8; 16]), realm_id);
        let restrictions = vec![PathRestriction {
            pattern: "/realm/g/group/data/**".to_string(),
            permission: Permission::READ,
        }];

        let auth = AuthContext::try_from(TokenClaims {
            sub: user_id.to_string(),
            iss: realm_id.to_base64(),
            iat: 1,
            exp: 2,
            jti: "token-id".to_string(),
            sid: None,
            session_kind: None,
            restrictions: Some(restrictions.clone()),
            issuer_pubkey: None,
            delegation_signature: None,
            name: None,
            via: None,
            auth_time: None,
        })
        .unwrap();

        assert_eq!(auth.user_id, user_id);
        assert_eq!(auth.realm_id, realm_id);
        assert_eq!(auth.path_restrictions, Some(restrictions));
    }

    #[test]
    fn converts_session_claims() {
        let realm_id = RealmId::from_bytes([7u8; 32]);
        let user_id = UserId::new(Ulid::from_bytes([9u8; 16]), realm_id);
        let sid = Ulid::from_bytes([8u8; 16]).to_string();
        let auth = AuthContext::try_from(TokenClaims {
            sub: user_id.to_string(),
            iss: realm_id.to_base64(),
            iat: 1,
            exp: 2,
            jti: "token-id".to_string(),
            sid: Some(sid.clone()),
            session_kind: Some(SessionKind::Assistant),
            restrictions: None,
            issuer_pubkey: None,
            delegation_signature: None,
            name: None,
            via: None,
            auth_time: None,
        })
        .unwrap();

        assert_eq!(auth.session.unwrap().sid, sid);
    }

    fn foreign_claims(kind: SessionKind, name: Option<String>) -> TokenClaims {
        let user_id = UserId::new(Ulid::from_bytes([9u8; 16]), RealmId::from_bytes([1u8; 32]));
        TokenClaims {
            sub: user_id.to_string(),
            iss: RealmId::from_bytes([7u8; 32]).to_base64(),
            iat: 1,
            exp: 2,
            jti: "token-id".to_string(),
            sid: Some(Ulid::from_bytes([8u8; 16]).to_string()),
            session_kind: Some(kind),
            restrictions: None,
            issuer_pubkey: None,
            delegation_signature: None,
            name,
            via: None,
            auth_time: None,
        }
    }

    #[test]
    fn foreign_only_federated() {
        // A foreign subject is accepted only in a federated session, with a bounded name.
        let auth =
            AuthContext::try_from(foreign_claims(SessionKind::Federated, Some("Ada".into())))
                .unwrap();
        assert_ne!(auth.user_id.realm_id, auth.realm_id);
        assert_eq!(auth.session.unwrap().name.as_deref(), Some("Ada"));
        for kind in [SessionKind::Portal, SessionKind::Api] {
            assert!(AuthContext::try_from(foreign_claims(kind, None)).is_err());
        }
        let long = "a".repeat(crate::federation::MAX_NAME_LEN + 1);
        assert!(AuthContext::try_from(foreign_claims(SessionKind::Federated, Some(long))).is_err());
    }

    #[test]
    fn linked_login_local() {
        // A linked login names a local account and the foreign login, only in a federated session.
        let realm_id = RealmId::from_bytes([7u8; 32]);
        let local = UserId::new(Ulid::from_bytes([3u8; 16]), realm_id);
        let foreign = foreign_claims(SessionKind::Federated, None).sub;
        let linked = |kind, sub: String, via: String| TokenClaims {
            sub,
            via: Some(via),
            ..foreign_claims(kind, None)
        };
        let claims = linked(SessionKind::Federated, local.to_string(), foreign.clone());
        let auth = AuthContext::try_from(claims).unwrap();
        assert_eq!(auth.user_id, local);
        assert_eq!(auth.session.unwrap().via.unwrap().to_string(), foreign);
        let portal = linked(SessionKind::Portal, local.to_string(), foreign.clone());
        assert!(AuthContext::try_from(portal).is_err());
        let both_foreign = linked(SessionKind::Federated, foreign.clone(), foreign);
        assert!(AuthContext::try_from(both_foreign).is_err());
        let local_via = linked(SessionKind::Federated, local.to_string(), local.to_string());
        assert!(AuthContext::try_from(local_via).is_err());
    }
}

#[cfg(test)]
mod test {
    use crate::structs::identity::auth::{Permission, Role};
    use crate::structs::identity::realm::RealmId;
    use crate::user::id::UserId;
    use std::collections::{HashMap, HashSet};
    use ulid::Ulid;

    #[test]
    pub fn test_role_conversion() {
        let role = Role {
            role_id: Ulid::generate(),
            name: "admin".to_string(),
            permissions: HashMap::from([(
                format!(
                    "/{}/g/{}/**",
                    RealmId([0u8; 32]),
                    Ulid::generate().to_string()
                ),
                Permission::WRITE,
            )]),
            assigned_users: HashSet::from([UserId::new(Ulid::generate(), RealmId([1u8; 32]))]),
        };

        let bytes = postcard::to_allocvec(&role).unwrap();
        let hydrated_role: Role = postcard::from_bytes(&bytes).unwrap();

        assert_eq!(role, hydrated_role);
    }

    #[test]
    pub fn public_role_scope() {
        let realm_id = RealmId([1u8; 32]);
        let other_realm_id = RealmId([2u8; 32]);
        let role = Role {
            role_id: Ulid::generate(),
            name: "public".to_string(),
            permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
            assigned_users: HashSet::from([UserId::nil(realm_id)]),
        };

        assert!(role.is_public(realm_id));
        assert!(!role.is_public(other_realm_id));

        let foreign_nil_role = Role {
            assigned_users: HashSet::from([UserId::nil(other_realm_id)]),
            ..role
        };
        assert!(!foreign_nil_role.is_public(realm_id));
    }
}
