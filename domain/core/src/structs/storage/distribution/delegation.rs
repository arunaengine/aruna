//! Defines the request-bound delegation a node signs when it forwards one verified S3 request
//! to the coordinator of a distributed bucket's range (D33). It is never a credential.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// It carries the caller's identity and restrictions for exactly one request.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::id::NodeId;
use crate::structs::identity::auth::{PathRestriction, SessionRef};
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::policy::PlacementPolicyRef;
use crate::structs::storage::blob::UserAccess;
use crate::structs::storage::origin::VersionOrigin;
use crate::structs::storage::share::SHARE_CREDENTIAL_PREFIX;
use crate::types::GroupId;
use crate::user::id::UserId;

/// The header a forwarded S3 request carries its delegation in.
pub const DELEGATION_HEADER: &str = "x-aruna-delegation";
/// Marks a read sent to a copy because the coordinator could not answer; the answer is stale.
pub const COPY_READ_HEADER: &str = "x-aruna-copy-read";
/// Guards an unversioned S3 delete marker so it commits only while this exact head version leads.
pub const HEAD_VERSION_HEADER: &str = "x-aruna-if-match-version-id";
/// The longest a delegation may be valid.
pub const MAX_VALID_SECS: u64 = 30;
/// Clock difference between nodes a delegation tolerates at its start.
const SKEW_SECS: u64 = 30;
/// The largest encoded delegation a target decodes.
const MAX_ENCODED: usize = 16 * 1024;
const DOMAIN: &str = "aruna-distribution-delegation-v1";
const DIGEST_DOMAIN: &[u8] = b"aruna-distribution-request-v1";
const BODY_DOMAIN: &[u8] = b"aruna-distribution-body-v1";
const TRAILER_DOMAIN: &str = "aruna-distribution-trailer-v1";
/// Room for the client's checksum in a body trailer; base64 SHA-256 needs 44 bytes.
const CHECKSUM_BYTES: usize = 64;
/// Bytes the issuer appends to a framed body: length, digest, checksum and signature.
pub const TRAILER_BYTES: usize = 8 + 32 + 1 + CHECKSUM_BYTES + 64;

/// How a delegation binds the request body.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Payload {
    /// The request has no body.
    Empty,
    /// The body streams and ends with a trailer the issuer signs over its length and digest;
    /// `checksum` names the algorithm of the client's verified trailing checksum it carries.
    Framed { checksum: Option<String> },
    /// A small body known in advance, bound by its digest.
    Digest([u8; 32]),
}

/// What the issuer signs at the end of a framed body; the target checks it before it commits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BodyTrailer {
    pub length: u64,
    pub digest: [u8; 32],
    /// The client's verified trailing checksum value, if the client sent one.
    pub checksum: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Delegation {
    pub realm_id: RealmId,
    /// The node that verified the caller's credential and signs this delegation.
    pub issuer: NodeId,
    /// The coordinator node the request is for.
    pub target: NodeId,
    pub set_id: Ulid,
    pub range_id: Ulid,
    pub user_id: UserId,
    /// The group the originating credential is bound to.
    pub group_id: GroupId,
    /// The access key and the session it was made in, see [`credential_id`].
    pub credential_id: String,
    pub restrictions: Option<Vec<PathRestriction>>,
    /// Unix seconds at which the originating credential expires.
    pub credential_expiry: u64,
    /// The S3 operation, such as `PutObject`.
    pub operation: String,
    pub bucket: String,
    pub key: String,
    pub copy_source: Option<String>,
    pub request_digest: [u8; 32],
    pub payload: Payload,
    pub nonce: [u8; 16],
    /// Unix seconds at which the issuer signed.
    pub issued_at: u64,
    pub valid_secs: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SignedDelegation {
    pub delegation: Delegation,
    pub signature: iroh::Signature,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum DelegationError {
    #[error("the delegation does not decode")]
    Encoding,
    #[error("the delegation signature does not verify")]
    Signature,
    #[error("the delegation is for another realm or node")]
    WrongTarget,
    #[error("the delegation is not valid at this time")]
    Expired,
    #[error("the delegation does not match the request")]
    RequestMismatch,
}

/// The id a delegation names for `access`: its key, then the kind and id of its session. An
/// earlier version takes the whole as one id; a field of its own it could not decode.
pub fn credential_id(access: &UserAccess) -> String {
    let key = &access.access_key;
    match &access.session {
        Some(session) => format!("{key}:{}:{}", session.kind, session.sid),
        None => key.clone(),
    }
}

/// The credential id of a person who acts without a key: the other node judges the account itself
/// and learns the session from this id.
pub fn session_credential(session: Option<&SessionRef>) -> String {
    let session = session.map(|session| format!(":{}:{}", session.kind, session.sid));
    session.unwrap_or_default()
}

impl Delegation {
    /// The access key and session that [`credential_id`] joined. A session that does not read is
    /// an error, never a key without one; a share link's id is no key and stays whole.
    pub fn credential(&self) -> Result<(&str, Option<SessionRef>), DelegationError> {
        let id = self.credential_id.as_str();
        let joined = id.split_once(':');
        let Some((key, named)) = joined.filter(|_| !id.starts_with(SHARE_CREDENTIAL_PREFIX)) else {
            return Ok((id, None));
        };
        let (kind, sid) = named.split_once(':').ok_or(DelegationError::Encoding)?;
        let kind = serde_json::from_value(kind.into()).map_err(|_| DelegationError::Encoding)?;
        let session = SessionRef {
            sid: sid.to_string(),
            kind,
            name: None,
            via: None,
        };
        Ok((key, Some(session)))
    }

    pub fn signing_bytes(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_allocvec(&(DOMAIN, self))
    }

    pub fn sign(self, secret: &iroh::SecretKey) -> SignedDelegation {
        let bytes = self.signing_bytes().unwrap_or_default();
        SignedDelegation {
            signature: secret.sign(&bytes),
            delegation: self,
        }
    }
}

impl SignedDelegation {
    /// Checks the issuer's signature, that this node and realm are the target, and that `now`
    /// (Unix seconds) lies inside both the delegation's and the credential's validity.
    pub fn verify(
        &self,
        realm_id: RealmId,
        target: NodeId,
        now: u64,
    ) -> Result<&Delegation, DelegationError> {
        let delegation = &self.delegation;
        let bytes = delegation
            .signing_bytes()
            .map_err(|_| DelegationError::Encoding)?;
        if delegation.issuer.verify(&bytes, &self.signature).is_err() {
            return Err(DelegationError::Signature);
        }
        if delegation.realm_id != realm_id || delegation.target != target {
            return Err(DelegationError::WrongTarget);
        }
        let ends = delegation
            .issued_at
            .saturating_add(delegation.valid_secs)
            .min(delegation.credential_expiry);
        let started = now.saturating_add(SKEW_SECS) >= delegation.issued_at;
        if delegation.valid_secs > MAX_VALID_SECS || !started || now > ends {
            return Err(DelegationError::Expired);
        }
        Ok(delegation)
    }

    pub fn encode(&self) -> Result<String, DelegationError> {
        let bytes = postcard::to_allocvec(self).map_err(|_| DelegationError::Encoding)?;
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn decode(value: &str) -> Result<Self, DelegationError> {
        if value.len() > MAX_ENCODED {
            return Err(DelegationError::Encoding);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(value)
            .map_err(|_| DelegationError::Encoding)?;
        postcard::from_bytes(&bytes).map_err(|_| DelegationError::Encoding)
    }
}

/// The digest a body is bound by, framed or known in advance.
pub fn body_hasher() -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    hasher.update(BODY_DOMAIN);
    hasher
}

pub fn body_digest(body: &[u8]) -> [u8; 32] {
    *body_hasher().update(body).finalize().as_bytes()
}

impl BodyTrailer {
    /// The bytes the issuer signs, bound to one delegation by its nonce.
    pub fn signing_bytes(&self, nonce: &[u8; 16]) -> Vec<u8> {
        postcard::to_allocvec(&(
            TRAILER_DOMAIN,
            nonce,
            self.length,
            self.digest,
            &self.checksum,
        ))
        .unwrap_or_default()
    }

    pub fn encode(
        &self,
        signature: &iroh::Signature,
    ) -> Result<[u8; TRAILER_BYTES], DelegationError> {
        let checksum = self.checksum.as_deref().unwrap_or_default().as_bytes();
        if checksum.len() > CHECKSUM_BYTES {
            return Err(DelegationError::Encoding);
        }
        let mut bytes = [0; TRAILER_BYTES];
        bytes[..8].copy_from_slice(&self.length.to_be_bytes());
        bytes[8..40].copy_from_slice(&self.digest);
        bytes[40] = checksum.len() as u8;
        bytes[41..41 + checksum.len()].copy_from_slice(checksum);
        bytes[41 + CHECKSUM_BYTES..].copy_from_slice(&signature.to_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Option<(Self, iroh::Signature)> {
        let bytes: &[u8; TRAILER_BYTES] = bytes.try_into().ok()?;
        let length = u64::from_be_bytes(bytes[..8].try_into().ok()?);
        let digest = bytes[8..40].try_into().ok()?;
        let size = usize::from(bytes[40]);
        let checksum = bytes
            .get(41..41 + size)
            .filter(|_| size <= CHECKSUM_BYTES)?;
        let checksum = match size {
            0 => None,
            _ => Some(String::from_utf8(checksum.to_vec()).ok()?),
        };
        let signature: [u8; 64] = bytes[41 + CHECKSUM_BYTES..].try_into().ok()?;
        let trailer = Self {
            length,
            digest,
            checksum,
        };
        Some((trailer, iroh::Signature::from_bytes(&signature)))
    }
}

/// Headers that describe a forwarded body.
pub const DIGEST_HEADERS: &[&str] = &[
    "content-length",
    "content-md5",
    "content-type",
    "x-amz-checksum-crc32",
    "x-amz-checksum-crc32c",
    "x-amz-checksum-crc64nvme",
    "x-amz-checksum-sha1",
    "x-amz-checksum-sha256",
];

/// Further headers the coordinator needs to store the same object.
pub const PASSED_HEADERS: &[&str] = &[
    "cache-control",
    "content-disposition",
    "content-language",
    "expires",
    "if-match",
    "if-modified-since",
    "if-none-match",
    "if-unmodified-since",
    "range",
    "x-amz-checksum-algorithm",
    "x-amz-checksum-type",
    "x-amz-mp-object-size",
    "x-amz-tagging",
    "x-amz-copy-source",
    "x-amz-copy-source-range",
    "x-amz-copy-source-if-match",
    "x-amz-copy-source-if-none-match",
    "x-amz-copy-source-if-modified-since",
    "x-amz-copy-source-if-unmodified-since",
    "x-amz-metadata-directive",
    "x-amz-tagging-directive",
    "x-amz-acl",
    "x-amz-checksum-mode",
    HEAD_VERSION_HEADER,
];

/// Whether a header carries request semantics a delegation must bind; `accept` selects a
/// folder index, which a forwarded read never asks for.
pub fn bound_header(name: &str) -> bool {
    DIGEST_HEADERS.contains(&name)
        || PASSED_HEADERS.contains(&name)
        || name == COPY_CONTEXT_HEADER
        || name == COPY_READ_HEADER
        || name == "accept"
        || name.starts_with("x-amz-meta-")
        || name.starts_with("x-amz-checksum-")
}

/// Binds a delegation to one request: method, bucket, key, query and the headers that
/// describe its body, given as lowercase name and value pairs in any order.
pub fn request_digest(
    method: &str,
    bucket: &str,
    key: &str,
    query: Option<&str>,
    headers: &[(&str, &str)],
) -> [u8; 32] {
    let mut headers = headers.to_vec();
    headers.sort_unstable();
    let bytes = postcard::to_allocvec(&(method, bucket, key, query, headers)).unwrap_or_default();
    let mut hasher = blake3::Hasher::new();
    hasher.update(DIGEST_DOMAIN);
    hasher.update(&bytes);
    *hasher.finalize().as_bytes()
}

/// The header a forwarded copy carries what it keeps of its source in, bound by the request's
/// digest; only a delegated request is read for it.
pub const COPY_CONTEXT_HEADER: &str = "x-aruna-copy-context";

/// What a copy that reaches its coordinator as a write keeps of its source, as a local copy
/// would: the source's placement refs, the need for encryption and the origin, a copy or a run.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CopyContext {
    pub policies: Vec<PlacementPolicyRef>,
    pub origin: Option<VersionOrigin>,
    /// The source lies in an encrypted bucket, so an unencrypted one takes no copy of it.
    pub encrypted: bool,
}

impl CopyContext {
    pub fn encode(&self) -> Result<String, DelegationError> {
        let bytes = postcard::to_allocvec(self).map_err(|_| DelegationError::Encoding)?;
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn decode(value: &str) -> Result<Self, DelegationError> {
        if value.len() > MAX_ENCODED {
            return Err(DelegationError::Encoding);
        }
        let mut bytes = URL_SAFE_NO_PAD
            .decode(value)
            .map_err(|_| DelegationError::Encoding)?;
        // An older node sends no `encrypted`, which then reads as false; else this byte is spare.
        bytes.push(0);
        let context: Self = postcard::from_bytes(&bytes).map_err(|_| DelegationError::Encoding)?;
        // It names only the version it copied or the run that made it, within the size budget.
        match &context.origin {
            None => Ok(context),
            Some(origin @ (VersionOrigin::Copy { .. } | VersionOrigin::Job { .. }))
                if origin.bounded() =>
            {
                Ok(context)
            }
            Some(_) => Err(DelegationError::Encoding),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(seed: u8) -> iroh::SecretKey {
        iroh::SecretKey::from_bytes(&[seed; 32])
    }

    fn delegation() -> Delegation {
        let realm_id = RealmId::from_bytes([9; 32]);
        Delegation {
            realm_id,
            issuer: secret(1).public(),
            target: secret(2).public(),
            set_id: Ulid::from_bytes([3; 16]),
            range_id: Ulid::from_bytes([4; 16]),
            user_id: UserId::local(Ulid::from_bytes([5; 16]), realm_id),
            group_id: Ulid::from_bytes([6; 16]),
            credential_id: "AKEY".to_string(),
            restrictions: None,
            credential_expiry: 1_000,
            operation: "PutObject".to_string(),
            bucket: "spire".to_string(),
            key: "a/b".to_string(),
            copy_source: None,
            request_digest: request_digest("PUT", "spire", "a/b", None, &[]),
            payload: Payload::Framed { checksum: None },
            nonce: [7; 16],
            issued_at: 100,
            valid_secs: 10,
        }
    }

    // A copy context survives its header; an origin that is neither a copy nor a run is refused.
    #[test]
    fn copy_context_bounded() {
        use crate::structs::storage::global_id::GlobalId;
        use crate::structs::storage::origin::OriginVersion;
        let context = CopyContext {
            policies: vec![PlacementPolicyRef {
                policy_id: Ulid::from_bytes([1; 16]),
                digest: [2; 32],
            }],
            origin: Some(VersionOrigin::Copy {
                from: OriginVersion::Global(GlobalId::Version {
                    realm_id: RealmId::from_bytes([9; 32]),
                    version_id: Ulid::from_bytes([3; 16]),
                }),
                job_id: None,
            }),
            encrypted: true,
        };
        let encoded = context.encode().unwrap();
        assert_eq!(CopyContext::decode(&encoded), Ok(context.clone()));
        // An older node ends its context before `encrypted`.
        let older = postcard::to_allocvec(&(&context.policies, &context.origin)).unwrap();
        let plain = CopyContext {
            encrypted: false,
            ..context
        };
        let older = CopyContext::decode(&URL_SAFE_NO_PAD.encode(older));
        assert_eq!(older, Ok(plain));
        let run = CopyContext {
            origin: Some(VersionOrigin::Job {
                run_id: Ulid::from_bytes([4; 16]),
                started_by: None,
            }),
            ..CopyContext::default()
        };
        assert_eq!(CopyContext::decode(&run.encode().unwrap()), Ok(run));
        let upload = CopyContext {
            policies: Vec::new(),
            origin: Some(VersionOrigin::Upload {
                node_id: secret(1).public(),
                device: None,
                client: None,
            }),
            encrypted: false,
        };
        let encoded = upload.encode().unwrap();
        assert_eq!(
            CopyContext::decode(&encoded),
            Err(DelegationError::Encoding)
        );
    }

    // The signed credential id carries the session of a key. An id of an earlier node, which is
    // the key alone, and a share link's id name no session; a broken one is refused.
    #[test]
    fn credential_names_session() {
        use crate::structs::identity::auth::SessionKind;
        let mut access = UserAccess {
            access_key: "AKEY".to_string(),
            user_identity: delegation().user_id,
            group_id: delegation().group_id,
            secret: crate::credential_encryption::EncryptedS3Secret::empty(),
            expiry: std::time::SystemTime::UNIX_EPOCH,
            path_restrictions: None,
            issued_by: [1; 32],
            revoked_at: None,
            session: None,
        };
        assert_eq!(credential_id(&access), "AKEY");
        assert_eq!(delegation().credential(), Ok(("AKEY", None)));
        for kind in [
            SessionKind::Portal,
            SessionKind::Assistant,
            SessionKind::Api,
            SessionKind::Federated,
        ] {
            access.session = Some(SessionRef {
                sid: "01J00000000000000000000000".to_string(),
                kind,
                name: None,
                via: None,
            });
            let mut named = delegation();
            named.credential_id = credential_id(&access);
            assert_eq!(named.credential(), Ok(("AKEY", access.session.clone())));
        }
        let mut other = delegation();
        other.credential_id = "share:01J00000000000000000000000".to_string();
        assert_eq!(other.credential(), Ok((&*other.credential_id, None)));
        for broken in ["AKEY:assistant", "AKEY:unheard:s1"] {
            other.credential_id = broken.to_string();
            assert_eq!(other.credential(), Err(DelegationError::Encoding));
        }
    }

    #[test]
    fn delegation_verifies_bound() {
        let signed = delegation().sign(&secret(1));
        let (realm, target) = (signed.delegation.realm_id, secret(2).public());
        let decoded = SignedDelegation::decode(&signed.encode().unwrap()).unwrap();
        assert_eq!(decoded.verify(realm, target, 105), Ok(&signed.delegation));
        assert_eq!(
            signed.verify(realm, secret(3).public(), 105),
            Err(DelegationError::WrongTarget)
        );
        assert_eq!(
            signed.verify(realm, target, 111),
            Err(DelegationError::Expired)
        );
        let mut forged = signed.clone();
        forged.delegation.key = "other".to_string();
        assert_eq!(
            forged.verify(realm, target, 105),
            Err(DelegationError::Signature)
        );
        let foreign = delegation().sign(&secret(8));
        assert_eq!(
            foreign.verify(realm, target, 105),
            Err(DelegationError::Signature)
        );
    }

    #[test]
    fn credential_bounds_validity() {
        let mut long = delegation();
        long.credential_expiry = 103;
        let signed = long.sign(&secret(1));
        let realm = signed.delegation.realm_id;
        assert_eq!(
            signed.verify(realm, secret(2).public(), 104),
            Err(DelegationError::Expired)
        );
        let mut endless = delegation();
        endless.valid_secs = MAX_VALID_SECS + 1;
        let signed = endless.sign(&secret(1));
        assert_eq!(
            signed.verify(realm, secret(2).public(), 101),
            Err(DelegationError::Expired)
        );
    }

    #[test]
    fn digest_binds_request() {
        let base = request_digest("PUT", "b", "k", None, &[("content-length", "3")]);
        let same = request_digest("PUT", "b", "k", None, &[("content-length", "3")]);
        assert_eq!(base, same);
        assert_ne!(
            base,
            request_digest("PUT", "b", "k2", None, &[("content-length", "3")])
        );
        assert_ne!(
            base,
            request_digest("PUT", "b", "k", None, &[("content-length", "4")])
        );
        assert_ne!(
            base,
            request_digest("DELETE", "b", "k", None, &[("content-length", "3")])
        );
    }

    #[test]
    fn trailers_round_trip() {
        let trailer = BodyTrailer {
            length: 3,
            digest: body_digest(b"abc"),
            checksum: Some("NSRBwg==".to_string()),
        };
        let signature = secret(1).sign(&trailer.signing_bytes(&[7; 16]));
        let bytes = trailer.encode(&signature).unwrap();
        let (decoded, read) = BodyTrailer::decode(&bytes).unwrap();
        assert_eq!(decoded, trailer);
        let bytes = decoded.signing_bytes(&[7; 16]);
        assert!(secret(1).public().verify(&bytes, &read).is_ok());
        // Another delegation's nonce does not verify the same trailer.
        let other = decoded.signing_bytes(&[8; 16]);
        assert!(secret(1).public().verify(&other, &read).is_err());
        assert!(BodyTrailer::decode(&bytes[..3]).is_none());
    }
}
