//! Tests linked logins: stale refusals, handoffs, single links and unlink cutoffs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::federation::{
    AcceptedRealms, FederationSettings, RealmDescriptor, RegistrationMode,
};
use aruna_core::handoff::secret_nonce;
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::decode_reducer_state;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::time::unix_timestamp_secs;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_ops_identity::realm::set_admin::{SetAdminConfig, SetAdminOperation};
use aruna_ops_identity::users::update_user::{UserWrite, UserWritten};
use aruna_runner::driver::drive_retry;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{run_between, task_context, write_entries};
use aruna_storage::storage::memory::MemoryStorage;
use ed25519_dalek::SigningKey;
use tempfile::{TempDir, tempdir};
use url::Url;

fn key() -> SigningKey {
    SigningKey::from_bytes(&[21; 32])
}

fn realm() -> RealmId {
    RealmId::from_bytes(key().verifying_key().to_bytes())
}

fn capabilities() -> NodeCapabilities {
    NodeCapabilities::management_node(key()).unwrap()
}

fn local(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), realm())
}

const SECRET: &[u8] = b"link attempt secret";

fn home_key() -> SigningKey {
    SigningKey::from_bytes(&[22; 32])
}

fn foreign() -> UserId {
    let home = RealmId::from_bytes(home_key().verifying_key().to_bytes());
    UserId::new(Ulid::from_bytes([1; 16]), home)
}

fn sid() -> String {
    Ulid::from_bytes([9; 16]).to_string()
}

fn descriptor() -> Signed<RealmDescriptor> {
    let descriptor = RealmDescriptor {
        realm_id: realm(),
        name: "B".to_string(),
        description: String::new(),
        api_url: Url::parse("https://b.example.org/api/v1").unwrap(),
        portal_url: Url::parse("https://b.example.org/").unwrap(),
        contact: None,
        login_providers: Vec::new(),
        issued_at: 1,
    };
    Signed::sign(descriptor, &capabilities()).unwrap()
}

/// A handoff of the home realm whose nonce hashes `secret`.
fn handoff(secret: &[u8], now: u64) -> Signed<LoginHandoff> {
    let nonce = secret_nonce(secret);
    let payload = LoginHandoff::new(
        foreign().realm_id,
        foreign(),
        &descriptor(),
        nonce,
        None,
        now,
        ulid::Ulid::from_bytes([7; 16]),
    );
    let home = NodeCapabilities::management_node(home_key()).unwrap();
    Signed::sign(payload.unwrap(), &home).unwrap()
}

fn session(user_id: UserId, kind: SessionKind) -> AuthContext {
    AuthContext {
        user_id,
        realm_id: realm(),
        path_restrictions: None,
        session: Some(SessionRef {
            sid: sid(),
            kind,
            name: None,
            via: None,
        }),
    }
}

fn actor(user_id: UserId) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[23; 32]).public(),
        user_id,
        realm_id: realm(),
    }
}

async fn put(context: &DriverContext, key_space: KeySpace, key: Vec<u8>, value: Vec<u8>) {
    aruna_runner::testing::write_value(&context.storage_handle, key_space, key, value).await;
}

/// Two active local accounts and a realm that admits logins of every realm.
async fn context() -> (TempDir, DriverContext) {
    let dir = tempdir().unwrap();
    let context = DriverContext {
        storage_handle: aruna_storage::storage::memory::MemoryStorage::open(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    for seed in [2, 3] {
        let user = User {
            user_id: local(seed),
            name: format!("user {seed}"),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: Default::default(),
        };
        let bytes = user.to_bytes(&actor(local(seed))).unwrap();
        put(&context, USER_KEYSPACE, local(seed).to_bytes(), bytes).await;
    }
    let descriptor = descriptor();
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 3);
    config.federation = Some(FederationSettings {
        name: "B".to_string(),
        description: String::new(),
        contact: None,
        login_providers: Vec::new(),
        api_url: descriptor.payload.api_url.clone(),
        portal_url: descriptor.payload.portal_url.clone(),
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::Any,
        descriptor,
    });
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let bytes = config.to_bytes(&actor(local(2))).unwrap();
    put(
        &context,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        bytes,
    )
    .await;
    (dir, context)
}

fn confirm(user: UserId, auth_time: Option<u64>, now: u64) -> ConfirmLinkOperation {
    ConfirmLinkOperation::new(ConfirmLinkConfig {
        auth_context: session(user, SessionKind::Portal),
        auth_time,
        handoff: handoff(&link_secret(&sid(), SECRET), now),
        secret: SECRET.to_vec(),
        node_capabilities: capabilities(),
        now,
        confirmation_id: Ulid::from_parts(now, 1),
    })
}

fn link(user: UserId, confirmation: Signed<LinkConfirmation>, now: u64) -> LinkLoginOperation {
    LinkLoginOperation::new(LinkLoginConfig {
        actor: actor(user),
        auth_context: session(user, SessionKind::Portal),
        auth_time: Some(now),
        confirmation,
        now,
    })
}

#[test]
fn stale_logins_refused() {
    // An old primary login, a child token without one, or another kind never confirms.
    let now = 10_000;
    for auth_time in [Some(now - MAX_LINK_SECS - 1), None] {
        let mut stale = confirm(local(2), auth_time, now);
        assert_eq!(stale.first(), Err(LinkLoginError::LocalRefused));
        let mut linking = link(local(2), confirmation(now), now);
        linking.config.auth_time = auth_time;
        assert_eq!(linking.first(), Err(LinkLoginError::LocalRefused));
    }
    let mut api = confirm(local(2), Some(now), now);
    api.config.auth_context = session(local(2), SessionKind::Api);
    assert_eq!(api.first(), Err(LinkLoginError::LocalRefused));
}

#[test]
fn unlink_needs_admin() {
    // Another caller is authorized before reading the target account; a refusal ends the run.
    let now = 10_000;
    let unlink = || {
        UnlinkLoginOperation::new(UnlinkLoginConfig {
            actor: actor(local(3)),
            auth_context: session(local(3), SessionKind::Portal),
            user_id: local(2),
            alias: foreign(),
            now,
        })
    };
    let mut refused = unlink();
    assert!(matches!(refused.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        refused.next(IoResult::Child(ChildOutcome::new(Ok::<
            _,
            AuthorizationError,
        >(false)))),
        Err(LinkLoginError::Unauthorized)
    );
    let mut allowed = unlink();
    assert!(matches!(allowed.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        allowed.next(IoResult::Child(ChildOutcome::new(Ok::<
            _,
            AuthorizationError,
        >(true)))),
        Ok(Next::Call(IoCall::Read(vec![user_read(&local(2))])))
    );
    assert_eq!(
        allowed.next(IoResult::Values(vec![None])),
        Err(LinkLoginError::NotLinked)
    );
}

#[tokio::test]
async fn unlinked_outsider_refused() {
    // An ordinary caller gets Unauthorized, never NotLinked, for an account without the link.
    use aruna_core::keyspaces::AUTH_KEYSPACE;
    use aruna_core::structs::identity::realm::RealmAuthorizationDocument;
    let (_dir, context) = context().await;
    let realm_doc = RealmAuthorizationDocument::default_realm_doc(realm());
    let bytes = realm_doc.to_bytes(&actor(local(2))).unwrap();
    put(&context, AUTH_KEYSPACE, realm().as_bytes().to_vec(), bytes).await;
    let operation = UnlinkLoginOperation::new(UnlinkLoginConfig {
        actor: actor(local(3)),
        auth_context: session(local(3), SessionKind::Portal),
        user_id: local(2),
        alias: foreign(),
        now: unix_timestamp_secs(),
    });
    assert_eq!(
        drive(operation, &context).await,
        Err(LinkLoginError::Unauthorized)
    );
}

#[test]
fn owner_skips_admin() {
    // The account owner reads their own record directly without a realm admin check.
    let mut owned = UnlinkLoginOperation::new(UnlinkLoginConfig {
        actor: actor(local(2)),
        auth_context: session(local(2), SessionKind::Portal),
        user_id: local(2),
        alias: foreign(),
        now: 10_000,
    });
    assert_eq!(
        owned.first(),
        Ok(Next::Call(IoCall::Read(vec![user_read(&local(2))])))
    );
    assert_eq!(
        owned.next(IoResult::Values(vec![None])),
        Err(LinkLoginError::NotLinked)
    );
}

fn confirmation(now: u64) -> Signed<LinkConfirmation> {
    let payload = LinkConfirmation {
        realm_id: realm(),
        action: LinkAction::Link,
        local_user: local(2),
        foreign_user: foreign(),
        foreign_issued_at: now,
        issued_at: now,
        expires_at: now + MAX_LINK_SECS,
        confirmation_id: Ulid::from_bytes([8; 16]),
    };
    Signed::sign(payload, &capabilities()).unwrap()
}

#[tokio::test]
async fn handoff_bound_attempt() {
    // Only a fresh handoff bound to this session's attempt confirms the foreign side.
    let (_dir, context) = context().await;
    let now = unix_timestamp_secs();
    let bound = drive(confirm(local(2), Some(now), now), &context).await;
    assert_eq!(bound.unwrap().payload.foreign_user, foreign());
    let other_sid = Ulid::from_bytes([10; 16]).to_string();
    for secret in [SECRET.to_vec(), link_secret(&other_sid, SECRET)] {
        let mut unbound = confirm(local(2), Some(now), now);
        unbound.config.handoff = handoff(&secret, now);
        let refused = drive(unbound, &context).await;
        assert_eq!(refused, Err(HandoffError::WrongSecret.into()));
    }
    let mut aged = confirm(local(2), Some(now), now);
    aged.config.handoff = handoff(&link_secret(&sid(), SECRET), now - MAX_LINK_SECS);
    let refused = drive(aged, &context).await;
    assert_eq!(refused, Err(HandoffError::BadLifetime.into()));
}

#[tokio::test]
async fn link_owned_once() {
    // The confirmed login links once; another account and another caller are refused.
    let (_dir, context) = context().await;
    let now = unix_timestamp_secs();
    let confirmation = drive(confirm(local(2), Some(now), now), &context)
        .await
        .unwrap();
    // A confirmation is only good for the account it names.
    let stolen = drive(link(local(3), confirmation.clone(), now), &context).await;
    assert_eq!(
        stolen,
        Err(LinkLoginError::Confirmation(LinkError::Unbound))
    );
    let user = drive(link(local(2), confirmation.clone(), now), &context)
        .await
        .unwrap();
    assert!(user.alias_user_ids.contains(&foreign()));
    // Replaying the confirmation while linked changes nothing.
    let replay = drive(link(local(2), confirmation, now), &context).await;
    assert!(replay.is_ok());
    let other = drive(confirm(local(3), Some(now), now), &context)
        .await
        .unwrap();
    let claimed = drive(link(local(3), other, now), &context).await;
    assert_eq!(
        claimed,
        Err(LinkLoginError::Update(UpdateUserError::AliasClaimed))
    );
}

/// The realm config with a cutoff of the foreign login after `now`.
async fn cutoff_config(context: &DriverContext, now: u64) -> (&'static str, Vec<u8>, Vec<u8>) {
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let key = target.storage_key().to_vec();
    let keyspace = target.storage_keyspace();
    let row = crate::tests::records::read_row(context, keyspace, key.clone());
    let mut config = RealmConfigDocument::from_bytes(&row.await.unwrap().unwrap()).unwrap();
    config
        .revoked_tokens
        .push(aruna_core::structs::identity::realm::TokenRevocation {
            token_hash: user_cutoff_hash(&foreign()),
            expires_at: user_cutoff_expiry(now + 1),
        });
    (keyspace, key, config.to_bytes(&actor(local(2))).unwrap())
}

#[tokio::test]
async fn cutoff_voids_confirmation() {
    // A cutoff of the foreign login after its session voids an unused or replayed confirmation.
    let (_dir, context) = context().await;
    let now = unix_timestamp_secs();
    let confirmation = drive(confirm(local(2), Some(now), now), &context)
        .await
        .unwrap();
    let (keyspace, key, bytes) = cutoff_config(&context, now).await;
    put(&context, keyspace, key, bytes).await;
    let linked = drive(link(local(2), confirmation, now), &context).await;
    assert_eq!(linked, Err(LinkLoginError::CutOff));
}

/// Writes its rows in a run of its own, outside any open transaction.
#[derive(Debug, PartialEq)]
struct OwnWrite(Vec<(KeySpace, Key, Value)>);

impl Operation for OwnWrite {
    type Output = ();
    type Error = UpdateUserError;

    fn first(&mut self) -> Result<Next<()>, UpdateUserError> {
        Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.0))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, UpdateUserError> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

/// Commits `write` outside the link's user transaction right after its first read inside it.
#[derive(Debug, PartialEq)]
struct Racing {
    update: UserWrite,
    write: Option<(KeySpace, Key, Value)>,
    held: Option<IoResult>,
}

impl Operation for Racing {
    type Output = UserWritten;
    type Error = UpdateUserError;

    fn transaction(&self) -> TransactionMode {
        self.update.transaction()
    }

    fn first(&mut self) -> Result<Next<UserWritten>, UpdateUserError> {
        self.update.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<UserWritten>, UpdateUserError> {
        if let Some(held) = self.held.take() {
            result.child::<(), UpdateUserError>()??;
            return self.update.next(held);
        }
        if matches!(result, IoResult::Values(_))
            && let Some(row) = self.write.take()
        {
            self.held = Some(result);
            return Ok(Next::Call(IoCall::child(OwnWrite(vec![row]))));
        }
        self.update.next(result)
    }
}

#[tokio::test]
async fn racing_cutoff_wins() {
    // A cutoff committed while the link's transaction is open is seen on its retry.
    let (_dir, context) = context().await;
    let now = unix_timestamp_secs();
    let confirmation = drive(confirm(local(2), Some(now), now), &context)
        .await
        .unwrap();
    let (key_space, key, value) = cutoff_config(&context, now).await;
    let input = link(local(2), confirmation, now).input();
    let mut first = true;
    let build = || Racing {
        update: UserWrite::new(input.clone(), local(2)),
        write: std::mem::take(&mut first)
            .then(|| (key_space, key.clone().into(), value.clone().into())),
        held: None,
    };
    let linked = drive_retry(build, &context, b"racing")
        .await
        .map(|(user, _)| user)
        .map_err(link_error);
    assert_eq!(linked, Err(LinkLoginError::CutOff));
    let row = crate::tests::records::read_row(&context, USER_KEYSPACE, local(2).to_bytes());
    let user = User::from_bytes(&row.await.unwrap().unwrap()).unwrap();
    assert!(!user.alias_user_ids.contains(&foreign()));
}

#[tokio::test]
async fn unlink_cuts_first() {
    // Only the owner unlinks here; the cutoff lands first and voids older confirmations.
    let (_dir, context) = context().await;
    let now = unix_timestamp_secs();
    let confirmation = drive(confirm(local(2), Some(now), now), &context)
        .await
        .unwrap();
    drive(link(local(2), confirmation.clone(), now), &context)
        .await
        .unwrap();
    let unlink = |caller: UserId| {
        UnlinkLoginOperation::new(UnlinkLoginConfig {
            actor: actor(caller),
            auth_context: session(caller, SessionKind::Portal),
            user_id: local(2),
            alias: foreign(),
            now,
        })
    };
    let stranger = drive(unlink(local(3)), &context).await;
    assert!(stranger.is_err());
    let user = drive(unlink(local(2)), &context).await.unwrap();
    assert!(!user.alias_user_ids.contains(&foreign()));
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let row = crate::tests::records::read_row(
        &context,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
    )
    .await
    .unwrap()
    .unwrap();
    let config = RealmConfigDocument::from_bytes(&row).unwrap();
    assert!(config.user_cutoff(&foreign(), now).is_some());
    let replay = drive(link(local(2), confirmation, now), &context).await;
    assert_eq!(replay, Err(LinkLoginError::CutOff));
}

// An administrator who loses the right while they unlink the login of another account changes the
// account no more. Other nodes would refuse the change and keep the login.
#[tokio::test]
async fn unlink_checks_again() {
    let first = actor(local(2));
    let set_admin = |admin| {
        SetAdminOperation::new(SetAdminConfig {
            actor: first.clone(),
            auth_context: AuthContext::from(&first),
            user_id: local(3),
            admin,
        })
    };
    let user = User {
        user_id: local(4),
        name: "linked".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: [foreign()].into(),
        attributes: Default::default(),
    };
    let copy_of = async |context: &DriverContext| {
        let rows = MemoryStorage::rows(&context.storage_handle).into_iter();
        let rows = rows.map(|((space, key), value)| (space, key, value));
        let copy = task_context(MemoryStorage::open());
        write_entries(&copy.storage_handle, rows.collect()).await;
        copy
    };
    let base = task_context(MemoryStorage::open());
    let found = CreateRealmOperation::new(CreateRealmConfig {
        actor: first.clone(),
        realm_description: "realm".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    });
    drive(found, &base).await.unwrap();
    let actor = first.clone();
    let claim = ClaimInitialOperation::new(ClaimInitialInput { actor });
    drive(claim, &base).await.unwrap();
    drive(set_admin(true), &base).await.unwrap();
    let bytes = user.to_bytes(&first).unwrap();
    put(&base, USER_KEYSPACE, local(4).to_bytes(), bytes).await;
    // The loss comes as finished rows, since an operation would wait for the paused one.
    let after = copy_of(&base).await;
    drive(set_admin(false), &after).await.unwrap();
    let before = MemoryStorage::rows(&base.storage_handle);
    let loss = MemoryStorage::rows(&after.storage_handle).into_iter();
    let loss = loss.filter(|(row, value)| before.get(row) != Some(value));
    let loss: Vec<_> = loss
        .map(|((space, key), value)| (space, key, value))
        .collect();

    let mut refused = false;
    for at in 0.. {
        let context = copy_of(&base).await;
        let caller = self::actor(local(3));
        let unlink = UnlinkLoginOperation::new(UnlinkLoginConfig {
            auth_context: AuthContext::from(&caller),
            actor: caller,
            user_id: local(4),
            alias: foreign(),
            now: unix_timestamp_secs(),
        });
        let lose = write_entries(&context.storage_handle, loss.clone());
        let running = drive(unlink, &context);
        let Some(done) = run_between(&context.storage_handle, at, running, lose).await else {
            assert!(refused, "the right never went before the change");
            break;
        };
        refused |= done == Err(LinkLoginError::Unauthorized);
        let rights = AdminDocumentTarget::Realm { realm_id: realm() };
        let rows = MemoryStorage::rows(&context.storage_handle);
        let state = &rows[&(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&rights))];
        let removed = decode_reducer_state(state).unwrap().clock;
        let outbox = rows
            .iter()
            .filter(|((space, _), _)| *space == SYNC_OUTBOX_KEYSPACE);
        for (_, record) in outbox {
            let record: DocumentOutboxRecord = postcard::from_bytes(record).unwrap();
            if let DocumentOutboxEvent::AdminOperation { event, .. } = record.event
                && record.target == (DocumentTarget::User { user_id: local(4) })
            {
                let known = event.known_clocks.unwrap().rights;
                assert!(
                    !known.covers(&removed),
                    "changed without the right at call {at}"
                );
            }
        }
    }
}
