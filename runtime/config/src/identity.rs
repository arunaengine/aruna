//! Holds the persisted node identity record, its storage and the identity error type.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[path = "identity_enrollment.rs"]
pub mod enrollment;

use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW};
use aruna_core::onboarding::{
    OnboardingMode, OnboardingPhase, OnboardingSecret, OnboardingSecretError,
};
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::node_state::{
    BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use byteview::ByteView;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;
use ed25519_dalek::pkcs8::{DecodePrivateKey, EncodePrivateKey, EncodePublicKey};
use rand::Rng;
use std::array::TryFromSliceError;
use std::string::FromUtf8Error;
use thiserror::Error;
use tracing::{info, warn};

/// A failure while reading, persisting, or enrolling a node identity.
#[derive(Error, Debug)]
pub enum IdentityError {
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    FromSliceError(#[from] TryFromSliceError),
    #[error(transparent)]
    Base64Error(#[from] base64::DecodeError),
    #[error(transparent)]
    SPKIError(#[from] ed25519_dalek::pkcs8::spki::Error),
    #[error(transparent)]
    PKCSError(#[from] ed25519_dalek::pkcs8::Error),
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    OnboardingSecretError(#[from] OnboardingSecretError),
    #[error(transparent)]
    ReqwestError(#[from] reqwest::Error),
    #[error(transparent)]
    Utf8Error(#[from] FromUtf8Error),
    #[error("onboarding bootstrap failed: {0}")]
    OnboardingBootstrapFailed(String),
    #[error("missing onboarding bootstrap material for {0:?} node")]
    MissingOnboardingMaterial(OnboardingMode),
    #[error("onboarding mode mismatch between secret and bootstrap response")]
    OnboardingModeMismatch,
    #[error("unexpected storage event while loading node state: {0}")]
    UnexpectedStorageEvent(String),
}

/// Prefix of the `NODE_STATE_KEYSPACE` row that keeps the keys of an unanswered enrollment.
const ENROLLMENT_KEYS_ROW: &[u8] = b"enrollment_keys/";

/// The persisted identity boundary.
pub struct IdentityStore<H: Handle> {
    storage: H,
}

impl<H: Handle> IdentityStore<H> {
    pub fn from_storage(storage: H) -> Self {
        Self { storage }
    }

    pub async fn load(&self) -> Result<Option<PersistedNodeState>, IdentityError> {
        load_node_state(&self.storage).await
    }

    pub async fn persist(&self, state: &PersistedNodeState) -> Result<(), IdentityError> {
        persist_node_state(&self.storage, state).await
    }

    /// The node and issuer key of an enrollment, stored before its first call: the realm may list
    /// the node although the answer is lost, so a repeat must name the same one.
    pub(crate) async fn enrollment_keys(
        &self,
        secret: &OnboardingSecret,
    ) -> Result<[SigningKey; 2], IdentityError> {
        let row = enrollment_row(secret);
        if let Some(bytes) = read_row(&self.storage, NODE_STATE_KEYSPACE, &row).await? {
            let keys: [[u8; 32]; 2] =
                postcard::from_bytes(&bytes).map_err(ConversionError::from)?;
            return Ok(keys.map(|key| SigningKey::from_bytes(&key)));
        }
        let keys = [fresh_signing_key(), fresh_signing_key()];
        let bytes = keys.each_ref().map(SigningKey::to_bytes);
        write_row(&self.storage, &row, &bytes).await?;
        Ok(keys)
    }

    /// Drops the kept keys of an enrollment once the identity row holds them.
    pub(crate) async fn drop_enrollment(
        &self,
        secret: &OnboardingSecret,
    ) -> Result<(), IdentityError> {
        delete_row(&self.storage, &enrollment_row(secret)).await
    }

    /// Mints a fresh realm management identity. Only a first boot with no
    /// persisted state calls this, so changing a settings type cannot rotate an
    /// existing identity.
    pub fn generate(&self) -> Result<PersistedNodeState, IdentityError> {
        generate_node_state()
    }

    pub fn capabilities(
        &self,
        state: &PersistedNodeState,
    ) -> Result<(RealmId, NodeCapabilities), IdentityError> {
        node_capabilities(state)
    }

    /// Moves a realm key a promotion handed over into the identity once the stored realm config
    /// lists this node as management. Any other identity drops a leftover key.
    pub async fn apply_promotion(
        &self,
        state: PersistedNodeState,
        node_id: NodeId,
    ) -> Result<PersistedNodeState, IdentityError> {
        let Some(bytes) = read_row(&self.storage, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW).await?
        else {
            return Ok(state);
        };
        let state = match &state.identity {
            PersistedNodeIdentity::Server { .. } => {
                if !listed_management(&self.storage, state.realm_id, node_id).await? {
                    return Ok(state);
                }
                let realm_id = state.realm_id;
                let pem = String::from_utf8(bytes.to_vec()).ok().filter(|pem| {
                    SigningKey::from_pkcs8_pem(pem)
                        .is_ok_and(|key| key.verifying_key().to_bytes() == *realm_id.as_bytes())
                });
                match pem {
                    None => {
                        warn!("Dropping a handed realm key that is not this realm's key");
                        state
                    }
                    Some(realm_private_pem) => {
                        let promoted = PersistedNodeState {
                            identity: PersistedNodeIdentity::Management { realm_private_pem },
                            ..state
                        };
                        self.persist(&promoted).await?;
                        info!("Applied the promotion to a management node");
                        promoted
                    }
                }
            }
            PersistedNodeIdentity::Management { .. } | PersistedNodeIdentity::User { .. } => state,
        };
        delete_row(&self.storage, PROMOTED_KEY_ROW).await?;
        Ok(state)
    }
}

fn enrollment_row(secret: &OnboardingSecret) -> Vec<u8> {
    [ENROLLMENT_KEYS_ROW, &secret.enrollment_id.to_bytes()].concat()
}

async fn delete_row(storage: &impl Handle, key: &[u8]) -> Result<(), IdentityError> {
    let delete = StorageEffect::Delete {
        key_space: NODE_STATE_KEYSPACE,
        key: ByteView::from(key),
        txn_id: None,
    };
    match storage.send_effect(Effect::Storage(delete)).await {
        Event::Storage(StorageEvent::DeleteResult { .. }) => Ok(()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(IdentityError::UnexpectedStorageEvent(format!("{other:?}"))),
    }
}

async fn read_row(
    storage: &impl Handle,
    key_space: &'static str,
    key: &[u8],
) -> Result<Option<ByteView>, IdentityError> {
    let read = StorageEffect::Read {
        key_space,
        key: ByteView::from(key),
        txn_id: None,
    };
    match storage.send_effect(Effect::Storage(read)).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(IdentityError::UnexpectedStorageEvent(format!("{other:?}"))),
    }
}

/// Whether the realm config this node holds lists it as a management node.
async fn listed_management(
    storage: &impl Handle,
    realm_id: RealmId,
    node_id: NodeId,
) -> Result<bool, IdentityError> {
    let target = DocumentTarget::RealmConfig { realm_id };
    let Some(bytes) = read_row(storage, target.storage_keyspace(), &target.storage_key()).await?
    else {
        return Ok(false);
    };
    let document = RealmConfigDocument::from_bytes(&bytes)?;
    let node_id = node_id.to_string();
    Ok(document
        .nodes
        .iter()
        .any(|node| node.node_id == node_id && node.kind == RealmNodeKind::Management))
}

pub(crate) fn node_capabilities(
    node_state: &PersistedNodeState,
) -> Result<(RealmId, NodeCapabilities), IdentityError> {
    match &node_state.identity {
        PersistedNodeIdentity::Management { realm_private_pem } => {
            let realm_signing_key = SigningKey::from_pkcs8_pem(realm_private_pem)?;
            let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
            let realm_verifying_key = realm_signing_key
                .verifying_key()
                .to_public_key_pem(LineEnding::default())?
                .as_bytes()
                .try_into()?;
            let realm_encoding_key = realm_signing_key
                .to_pkcs8_pem(LineEnding::default())?
                .as_bytes()
                .try_into()?;

            Ok((
                realm_id,
                NodeCapabilities::Management {
                    realm_signing_key,
                    realm_verifying_key,
                    realm_encoding_key,
                },
            ))
        }
        PersistedNodeIdentity::Server {
            private_key_pem,
            delegation_signature,
        } => Ok((
            node_state.realm_id,
            NodeCapabilities::server_node(
                SigningKey::from_pkcs8_pem(private_key_pem)?,
                node_state.realm_id,
                delegation_signature.clone(),
            )?,
        )),
        PersistedNodeIdentity::User { .. } => Ok((
            node_state.realm_id,
            NodeCapabilities::user_node(node_state.realm_id)?,
        )),
    }
}

/// A fresh Ed25519 signing key from operating-system randomness.
pub(crate) fn fresh_signing_key() -> SigningKey {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    SigningKey::from_bytes(&bytes)
}

pub(crate) fn generate_node_state() -> Result<PersistedNodeState, IdentityError> {
    let realm_signing_key = fresh_signing_key();
    let node_signing_key = fresh_signing_key();

    Ok(PersistedNodeState {
        boot_origin: BootOrigin::InitializedRealm,
        status: PersistedNodeStatus::PendingInitialization,
        realm_id: RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes()),
        net_secret_key: node_signing_key.to_bytes(),
        onboarding_phase: None,
        onboarding_sync_ticket: None,
        identity: PersistedNodeIdentity::Management {
            realm_private_pem: realm_signing_key
                .to_pkcs8_pem(LineEnding::default())?
                .to_string(),
        },
    })
}

pub(crate) async fn load_node_state(
    storage: &impl Handle,
) -> Result<Option<PersistedNodeState>, IdentityError> {
    match storage
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: NODE_STATE_KEYSPACE,
            key: ByteView::from(NODE_STATE_KEY),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => Ok(Some(
            postcard::from_bytes(&bytes).map_err(ConversionError::from)?,
        )),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => Ok(None),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(IdentityError::UnexpectedStorageEvent(format!("{other:?}"))),
    }
}

pub(crate) async fn persist_node_state(
    storage: &impl Handle,
    node_state: &PersistedNodeState,
) -> Result<(), IdentityError> {
    write_row(storage, NODE_STATE_KEY, node_state).await
}

async fn write_row(
    storage: &impl Handle,
    key: &[u8],
    row: &impl serde::Serialize,
) -> Result<(), IdentityError> {
    let value = postcard::to_allocvec(row).map_err(ConversionError::from)?;
    match storage
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: NODE_STATE_KEYSPACE,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(IdentityError::UnexpectedStorageEvent(format!("{other:?}"))),
    }
}
/// Marks a persisted state complete. The transition lives with the record it
/// writes, not with the configuration that reads it.
pub async fn mark_state_complete(
    storage: &impl Handle,
    node_state: &PersistedNodeState,
) -> Result<(), IdentityError> {
    if matches!(node_state.status, PersistedNodeStatus::Complete) {
        return Ok(());
    }

    let mut updated_state = node_state.clone();
    updated_state.status = PersistedNodeStatus::Complete;
    updated_state.onboarding_phase = None;
    updated_state.onboarding_sync_ticket = None;
    persist_node_state(storage, &updated_state).await
}

/// Records the onboarding phase a pending joiner reached.
pub async fn mark_onboarding_phase(
    storage: &impl Handle,
    node_state: &PersistedNodeState,
    phase: OnboardingPhase,
) -> Result<(), IdentityError> {
    let mut updated_state = node_state.clone();
    updated_state.onboarding_phase = Some(phase);
    persist_node_state(storage, &updated_state).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::keys::generate_signing_key;
    use aruna_core::user::id::UserId;
    use aruna_storage::storage::handle::StorageHandle;
    use aruna_storage::storage::memory::MemoryStorage;

    /// The persisted record keeps its byte layout across the ownership move:
    /// the stored encoding is part of the deployed compatibility surface.
    #[test]
    fn persisted_state_stable() {
        let state = PersistedNodeState {
            boot_origin: BootOrigin::InitializedRealm,
            status: PersistedNodeStatus::PendingInitialization,
            realm_id: RealmId::from_bytes([1u8; 32]),
            net_secret_key: [2u8; 32],
            onboarding_phase: None,
            onboarding_sync_ticket: None,
            identity: PersistedNodeIdentity::Management {
                realm_private_pem: "pem".to_string(),
            },
        };
        let encoded = postcard::to_allocvec(&state).expect("state encodes");
        let decoded: PersistedNodeState = postcard::from_bytes(&encoded).expect("state decodes");
        assert_eq!(decoded, state);
        // A fixed field order check: the first field is the boot origin tag.
        assert_eq!(encoded[0], 0, "boot origin keeps its encoded variant tag");
    }

    /// Frozen bytes from the prior persisted format, one per identity shape and
    /// onboarding state. Never regenerate them by the current encoder: a layout
    /// change must fail decode, not just a malformed-bytes check.
    #[test]
    fn historical_fixtures_decode() {
        let fixtures: &[(&str, &str, PersistedNodeState)] = &[
            (
                "management pending initialization",
                "0000010101010101010101010101010101010101010101010101010101010101010102020202020202020202020202020202020202020202020202020202020202020000000370656d",
                PersistedNodeState {
                    boot_origin: BootOrigin::InitializedRealm,
                    status: PersistedNodeStatus::PendingInitialization,
                    realm_id: RealmId::from_bytes([1u8; 32]),
                    net_secret_key: [2u8; 32],
                    onboarding_phase: None,
                    onboarding_sync_ticket: None,
                    identity: PersistedNodeIdentity::Management {
                        realm_private_pem: "pem".to_string(),
                    },
                },
            ),
            (
                "user complete",
                "0102030303030303030303030303030303030303030303030303030303030303030304040404040404040404040404040404040404040404040404040404040404040000021a30303030303030303030303030303030303030303030303030300303030303030303030303030303030303030303030303030303030303030303",
                PersistedNodeState {
                    boot_origin: BootOrigin::Onboarded,
                    status: PersistedNodeStatus::Complete,
                    realm_id: RealmId::from_bytes([3u8; 32]),
                    net_secret_key: [4u8; 32],
                    onboarding_phase: None,
                    onboarding_sync_ticket: None,
                    identity: PersistedNodeIdentity::User {
                        owner: UserId::nil(RealmId::from_bytes([3u8; 32])),
                    },
                },
            ),
            (
                "user pending onboarding",
                "010105050505050505050505050505050505050505050505050505050505050505050606060606060606060606060606060606060606060606060606060606060606010001067469636b6574021a30303030303030303030303030303030303030303030303030300505050505050505050505050505050505050505050505050505050505050505",
                PersistedNodeState {
                    boot_origin: BootOrigin::Onboarded,
                    status: PersistedNodeStatus::PendingOnboarding,
                    realm_id: RealmId::from_bytes([5u8; 32]),
                    net_secret_key: [6u8; 32],
                    onboarding_phase: Some(OnboardingPhase::Bootstrapped),
                    onboarding_sync_ticket: Some("ticket".to_string()),
                    identity: PersistedNodeIdentity::User {
                        owner: UserId::nil(RealmId::from_bytes([5u8; 32])),
                    },
                },
            ),
        ];

        for (label, encoded_hex, expected) in fixtures {
            let encoded =
                hex::decode(encoded_hex).unwrap_or_else(|error| panic!("{label}: {error}"));
            let decoded: PersistedNodeState = postcard::from_bytes(&encoded)
                .unwrap_or_else(|error| panic!("{label}: historical bytes must decode: {error}"));
            assert_eq!(&decoded, expected, "{label}: decoded value");
            assert_eq!(
                postcard::to_allocvec(&decoded).expect("state encodes"),
                encoded,
                "{label}: the encoding is part of the persisted format"
            );
        }
    }

    #[tokio::test]
    async fn corrupt_identity_rejected() {
        use aruna_core::effects::Effect;
        use aruna_core::handle::Handle;
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;

        let storage = MemoryStorage::open();
        storage
            .send_effect(Effect::Storage(aruna_core::effects::StorageEffect::Write {
                key_space: NODE_STATE_KEYSPACE,
                key: b"node_state".to_vec().into(),
                value: b"not-postcard".to_vec().into(),
                txn_id: None,
            }))
            .await;

        let store = IdentityStore::from_storage(storage);
        assert!(store.load().await.is_err(), "corrupt bytes must not decode");
    }

    #[test]
    fn realm_mismatch_detected() {
        // Only a management identity derives its realm from key material; a
        // corrupted realm field must be detectable against the derived one.
        let store = IdentityStore::from_storage(MemoryStorage::open());
        let mut management = store.generate().unwrap();
        let (derived, capabilities) = store.capabilities(&management).unwrap();
        assert_eq!(derived, management.realm_id);
        assert!(matches!(capabilities, NodeCapabilities::Management { .. }));

        management.realm_id = RealmId::from_bytes([0u8; 32]);
        let (derived, _) = store.capabilities(&management).unwrap();
        assert_ne!(
            derived, management.realm_id,
            "a mismatched persisted realm must be detectable"
        );
    }

    async fn write_row(
        storage: &StorageHandle,
        key_space: &'static str,
        key: &[u8],
        value: Vec<u8>,
    ) {
        let write = StorageEffect::Write {
            key_space,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        };
        storage.send_effect(Effect::Storage(write)).await;
    }

    async fn write_config(
        storage: &StorageHandle,
        realm_id: RealmId,
        node: NodeId,
        kind: RealmNodeKind,
    ) {
        let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
        document.ensure_node(node, kind);
        let target = DocumentTarget::RealmConfig { realm_id };
        let bytes = postcard::to_allocvec(&document).unwrap();
        write_row(
            storage,
            target.storage_keyspace(),
            &target.storage_key(),
            bytes,
        )
        .await;
    }

    fn pem(key: &SigningKey) -> Vec<u8> {
        key.to_pkcs8_pem(LineEnding::default())
            .unwrap()
            .as_bytes()
            .to_vec()
    }

    /// A server node of the realm `realm_key` signs, its node id and its store.
    fn server_node(
        realm_key: &SigningKey,
    ) -> (
        PersistedNodeState,
        NodeId,
        IdentityStore<StorageHandle>,
        StorageHandle,
    ) {
        let storage = MemoryStorage::open();
        let state = PersistedNodeState {
            boot_origin: BootOrigin::Onboarded,
            status: PersistedNodeStatus::Complete,
            realm_id: RealmId::from_bytes(realm_key.verifying_key().to_bytes()),
            net_secret_key: [5; 32],
            onboarding_phase: None,
            onboarding_sync_ticket: None,
            identity: PersistedNodeIdentity::Server {
                private_key_pem: String::from_utf8(pem(&generate_signing_key())).unwrap(),
                delegation_signature: "delegation".to_string(),
            },
        };
        let node_id = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
        let store = IdentityStore::from_storage(storage.clone());
        (state, node_id, store, storage)
    }

    #[tokio::test]
    async fn promotion_needs_config() {
        let realm_key = generate_signing_key();
        let (state, node_id, store, storage) = server_node(&realm_key);
        write_row(
            &storage,
            NODE_STATE_KEYSPACE,
            PROMOTED_KEY_ROW,
            pem(&realm_key),
        )
        .await;

        let waiting = store.apply_promotion(state.clone(), node_id).await.unwrap();
        assert_eq!(
            waiting, state,
            "no realm config lists the node as management yet"
        );
        write_config(&storage, state.realm_id, node_id, RealmNodeKind::Server).await;
        let waiting = store.apply_promotion(state.clone(), node_id).await.unwrap();
        assert_eq!(waiting, state, "a server listing keeps the node a server");

        write_config(&storage, state.realm_id, node_id, RealmNodeKind::Management).await;
        let promoted = store.apply_promotion(state.clone(), node_id).await.unwrap();
        let (realm_id, capabilities) = store.capabilities(&promoted).unwrap();
        assert_eq!(realm_id, state.realm_id);
        assert!(matches!(capabilities, NodeCapabilities::Management { .. }));
        assert_eq!(store.load().await.unwrap(), Some(promoted.clone()));
        let row = read_row(&storage, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW)
            .await
            .unwrap();
        assert!(row.is_none(), "the applied key leaves the staging row");
        let again = store
            .apply_promotion(promoted.clone(), node_id)
            .await
            .unwrap();
        assert_eq!(again, promoted);
    }

    #[tokio::test]
    async fn foreign_key_dropped() {
        let realm_key = generate_signing_key();
        let (state, node_id, store, storage) = server_node(&realm_key);
        write_config(&storage, state.realm_id, node_id, RealmNodeKind::Management).await;
        for row in [pem(&generate_signing_key()), b"not a key".to_vec()] {
            write_row(&storage, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW, row).await;
            let kept = store.apply_promotion(state.clone(), node_id).await.unwrap();
            assert_eq!(kept, state, "a bad row never blocks or changes the start");
            let row = read_row(&storage, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW)
                .await
                .unwrap();
            assert!(row.is_none());
        }
    }

    #[tokio::test]
    async fn leftover_row_dropped() {
        let realm_key = generate_signing_key();
        let (state, node_id, store, storage) = server_node(&realm_key);
        let management = PersistedNodeState {
            identity: PersistedNodeIdentity::Management {
                realm_private_pem: String::from_utf8(pem(&realm_key)).unwrap(),
            },
            ..state
        };
        write_row(
            &storage,
            NODE_STATE_KEYSPACE,
            PROMOTED_KEY_ROW,
            pem(&realm_key),
        )
        .await;

        let kept = store
            .apply_promotion(management.clone(), node_id)
            .await
            .unwrap();
        assert_eq!(kept, management);
        let row = read_row(&storage, NODE_STATE_KEYSPACE, PROMOTED_KEY_ROW)
            .await
            .unwrap();
        assert!(row.is_none());
    }
}
