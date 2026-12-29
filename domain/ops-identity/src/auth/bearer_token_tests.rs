//! Tests the bearer token checks as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::create_token::{CreateTokenConfig, mint_token};
use aruna_core::calls::ChildOutcome;
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::operation::boxed_suboperation;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, SessionKind, SessionRef};
use aruna_core::structs::identity::realm::TokenRevocation;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{memory_context, write_value};
use ed25519_dalek::SigningKey;

const FIXED_NOW: u64 = 1_800_000_000;

fn actor(realm_id: RealmId) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    }
}

fn config_row(config: &RealmConfigDocument) -> IoResult {
    let bytes = config.to_bytes(&actor(config.realm_id)).unwrap();
    IoResult::Values(vec![Some(bytes.into())])
}

/// The rows of a token check: the config, and none for the account.
fn account_rows(config: &RealmConfigDocument) -> IoResult {
    let bytes = config.to_bytes(&actor(config.realm_id)).unwrap();
    IoResult::Values(vec![Some(bytes.into()), None])
}

fn absent() -> IoResult {
    IoResult::Values(vec![None])
}

fn revoked_answer(row: IoResult) -> Result<Next<bool>, ArunaBearerError> {
    let mut operation = TokenRevokedOperation::new(RealmId::from_bytes([7; 32]), "token-hash");
    operation.stamp(FIXED_NOW * 1000);
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    operation.next(row)
}

#[test]
fn missing_config_denies() {
    assert!(matches!(revoked_answer(absent()), Ok(Next::Done(true))));
}

#[test]
fn unreadable_config_errors() {
    // An undecodable document is a failed read, not an absent one: it must
    // surface as unavailable instead of silently meaning "revoked".
    let garbage = IoResult::Values(vec![Some(vec![0xff; 8].into())]);
    assert!(matches!(
        revoked_answer(garbage),
        Err(ArunaBearerError::RevocationUnavailable)
    ));
}

#[test]
fn config_recovery_allows() {
    let config = RealmConfigDocument::default_for_realm(RealmId::from_bytes([7; 32]), Vec::new());
    assert!(matches!(
        revoked_answer(config_row(&config)),
        Ok(Next::Done(false))
    ));
}

fn grant(realm: RealmId, via: Option<UserId>, expires_at_secs: u64) -> TokenGrant {
    TokenGrant {
        token_hash: "hash".to_string(),
        issuer: realm,
        issued_at_secs: 1,
        expires_at_secs,
        via,
    }
}

#[test]
fn checks_saved_grant() {
    // A realm without its config denies, like a revoked token; an expired grant too.
    let realm = RealmId::from_bytes([1; 32]);
    let user = UserId::local(ulid::Ulid::from_parts(5, 5), realm);
    let mut live = GrantValidOperation::new(&grant(realm, None, u64::MAX), &user);
    live.stamp(FIXED_NOW * 1000);
    live.first().unwrap();
    assert!(matches!(live.next(absent()), Ok(Next::Done(false))));
    let config = RealmConfigDocument::new(realm, Vec::new(), 2);
    let mut valid = GrantValidOperation::new(&grant(realm, None, u64::MAX), &user);
    valid.stamp(FIXED_NOW * 1000);
    valid.first().unwrap();
    assert!(matches!(
        valid.next(config_row(&config)),
        Ok(Next::Done(true))
    ));
    let mut expired = GrantValidOperation::new(&grant(realm, None, 1), &user);
    expired.stamp(FIXED_NOW * 1000);
    assert!(matches!(expired.first(), Ok(Next::Done(false))));
}

#[test]
fn lasting_grants_revocable() {
    // A job's grant outlives its token, but a revocation made while the token lived refuses it
    // past the token's expiry too, and the grant ends once its revocation entry may lapse.
    let realm = RealmId::from_bytes([1; 32]);
    let user = UserId::local(ulid::Ulid::from_parts(5, 5), realm);
    let expired = grant(realm, None, FIXED_NOW - 3_600);
    let check = |config: &RealmConfigDocument, now: u64| {
        let mut operation = GrantValidOperation::new(&expired, &user).lasting();
        operation.stamp(now * 1000);
        match operation.first() {
            Ok(Next::Done(valid)) => valid,
            _ => matches!(operation.next(config_row(config)), Ok(Next::Done(true))),
        }
    };
    let mut config = RealmConfigDocument::new(realm, Vec::new(), 2);
    assert!(check(&config, FIXED_NOW));
    let mut plain = GrantValidOperation::new(&expired, &user);
    plain.stamp(FIXED_NOW * 1000);
    assert!(matches!(plain.first(), Ok(Next::Done(false))));
    config.revoked_tokens.push(TokenRevocation {
        token_hash: "hash".to_string(),
        expires_at: aruna_core::auth::token_revocation_expiry(expired.expires_at_secs),
    });
    assert!(!check(&config, FIXED_NOW));
    let lapsed = expired.expires_at_secs + aruna_core::auth::LASTING_GRANT_SECS + 1;
    assert!(!check(
        &RealmConfigDocument::new(realm, Vec::new(), 2),
        lapsed
    ));
}

#[test]
fn sign_outs_keep() {
    // Many sign-outs move the cutoff of bearer tokens: it refuses the token, not a job it admitted.
    let realm = RealmId::from_bytes([1; 32]);
    let user = UserId::local(ulid::Ulid::from_parts(5, 5), realm);
    let mut grant = grant(realm, None, u64::MAX);
    grant.issued_at_secs = FIXED_NOW - 60;
    let cutoff = aruna_core::auth::user_cutoff_expiry(FIXED_NOW - 30);
    let valid = |hash: String, lasting: bool| {
        let mut config = RealmConfigDocument::new(realm, Vec::new(), 2);
        config.revoked_tokens.push(TokenRevocation {
            token_hash: hash,
            expires_at: cutoff,
        });
        let mut check = GrantValidOperation::new(&grant, &user);
        check.lasting = lasting;
        check.stamp(FIXED_NOW * 1000);
        check.first().unwrap();
        matches!(check.next(config_row(&config)), Ok(Next::Done(true)))
    };
    let signed_out = || aruna_core::auth::session_cutoff_hash(&user);
    let ended = || aruna_core::auth::user_cutoff_hash(&user);
    assert!(!valid(signed_out(), false));
    assert!(valid(signed_out(), true));
    assert!(!valid(ended(), true));
}

#[test]
fn linked_grant_resolves() {
    // A grant through a linked login holds only while the link names its user.
    let realm = RealmId::from_bytes([1; 32]);
    let user = UserId::local(ulid::Ulid::from_parts(5, 5), realm);
    let via = UserId::new(ulid::Ulid::from_parts(6, 6), RealmId::from_bytes([2; 32]));
    let config = RealmConfigDocument::new(realm, Vec::new(), 2);
    for (owner, valid) in [(Some(user), true), (None, false)] {
        let mut operation = GrantValidOperation::new(&grant(realm, Some(via), u64::MAX), &user);
        operation.stamp(FIXED_NOW * 1000);
        operation.first().unwrap();
        let turn = operation.next(config_row(&config));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let answer: Result<Option<UserId>, ArunaBearerError> = Ok(owner);
        let done = operation.next(IoResult::Child(ChildOutcome::new(answer)));
        assert!(matches!(done, Ok(Next::Done(found)) if found == valid));
    }
}

fn lifetime_claims(iat: u64, exp: u64) -> TokenClaims {
    TokenClaims {
        sub: UserId::nil(RealmId::from_bytes([12; 32])).to_string(),
        iss: RealmId::from_bytes([12; 32]).to_base64(),
        iat,
        exp,
        jti: "token-id".to_string(),
        sid: None,
        session_kind: None,
        restrictions: None,
        issuer_pubkey: None,
        delegation_signature: None,
        name: None,
        via: None,
        auth_time: None,
    }
}

fn judged(claims: &TokenClaims) -> Result<(), ArunaBearerError> {
    let trusted = HashSet::from([RealmId::from_bytes([12; 32])]);
    validate_bearer_claims(&trusted, FIXED_NOW, claims)
}

#[test]
fn rejects_aged_token() {
    // An overlong token must stay rejected as it ages: the bound is the
    // signed lifetime, not the validity still remaining.
    let max = aruna_core::auth::MAX_TOKEN_LIFETIME;
    assert!(matches!(
        judged(&lifetime_claims(FIXED_NOW - max, FIXED_NOW + 600)),
        Err(ArunaBearerError::LifetimeTooLong)
    ));
    // A token signed within the bound still validates.
    judged(&lifetime_claims(FIXED_NOW, FIXED_NOW + 600)).unwrap();
}

#[test]
fn rejects_future_issuance() {
    let skewed = FIXED_NOW + aruna_core::auth::REVOCATION_GRACE_SECS + 60;
    assert!(matches!(
        judged(&lifetime_claims(skewed, skewed + 600)),
        Err(ArunaBearerError::LifetimeTooLong)
    ));
}

#[test]
fn rejects_expired_claims() {
    // Expiry is decided by the given clock, not by real time passing.
    assert!(matches!(
        judged(&lifetime_claims(FIXED_NOW - 1200, FIXED_NOW - 600)),
        Err(ArunaBearerError::Expired)
    ));
}

struct Minted {
    token: String,
    realm_id: RealmId,
    local: UserId,
    via: UserId,
    now: u64,
}

fn linked_token() -> Minted {
    minted_at(FIXED_NOW)
}

fn minted_at(now: u64) -> Minted {
    let key = SigningKey::from_bytes(&[13; 32]);
    let realm_id = RealmId::from_bytes(key.verifying_key().to_bytes());
    let local = UserId::local(ulid::Ulid::from_bytes([1; 16]), realm_id);
    let via = UserId::new(
        ulid::Ulid::from_bytes([2; 16]),
        RealmId::from_bytes([14; 32]),
    );
    let token = mint_token(
        &CreateTokenConfig {
            time: now,
            expiry: Some(now + 600),
            user_id: local,
            realm_id,
            node_capabilities: NodeCapabilities::management_node(key).unwrap(),
            session: Some(SessionRef {
                sid: ulid::Ulid::from_bytes([3; 16]).to_string(),
                kind: SessionKind::Federated,
                name: None,
                via: Some(via),
            }),
            restrictions: None,
        },
        ulid::Ulid::from_bytes([4; 16]),
    )
    .unwrap();
    Minted {
        token,
        realm_id,
        local,
        via,
        now,
    }
}

fn decoding(minted: &Minted, revocation: RevocationCheck) -> DecodeTokenOperation {
    let checks = TokenChecks {
        trust: IssuerTrust::Listed(HashSet::from([minted.realm_id])),
        revocation,
        linked_realm: Some(minted.realm_id),
        keys: IssuerKeys::Uncached,
    };
    let mut operation = DecodeTokenOperation::new(&minted.token, checks);
    operation.stamp(minted.now * 1000);
    operation
}

fn owner_answer(owner: Option<UserId>) -> IoResult {
    let answer: Result<Option<UserId>, ArunaBearerError> = Ok(owner);
    IoResult::Child(ChildOutcome::new(answer))
}

#[test]
fn linked_login_checked() {
    // A linked session lives only while its link resolves to the token's user.
    let minted = linked_token();
    let mut linked = decoding(&minted, RevocationCheck::Skipped);
    assert!(matches!(linked.first(), Ok(Next::Call(IoCall::Child(_)))));
    let Ok(Next::Done(claims)) = linked.next(owner_answer(Some(minted.local))) else {
        panic!("expected the claims");
    };
    assert_eq!(claims.via, Some(minted.via.to_string()));
    let mut unlinked = decoding(&minted, RevocationCheck::Skipped);
    unlinked.first().unwrap();
    assert!(matches!(
        unlinked.next(owner_answer(None)),
        Err(ArunaBearerError::TokenRevoked)
    ));
}

#[test]
fn expiry_uses_stamp() {
    // An old token is judged at the stamped time only, so it is valid up to its expiry.
    let minted = minted_at(1_000_000_000);
    let expiry_ms = (minted.now + 600) * 1000;
    let mut live = decoding(&minted, RevocationCheck::Skipped);
    live.stamp(expiry_ms);
    assert!(matches!(live.first(), Ok(Next::Call(IoCall::Child(_)))));
    let mut late = decoding(&minted, RevocationCheck::Skipped);
    late.stamp(expiry_ms + 1000);
    assert!(matches!(late.first(), Err(ArunaBearerError::Expired)));
}

#[test]
fn ends_ask_wall() {
    // The runner judges both by the wall clock where it jumped ahead, also below a caller.
    let minted = minted_at(1_000_000_000);
    let decode = decoding(&minted, RevocationCheck::Skipped);
    let user = UserId::local(ulid::Ulid::from_parts(5, 5), realm_of(1));
    let saved = GrantValidOperation::new(&grant(realm_of(1), None, 1), &user);
    assert!(boxed_suboperation(decode, |_| Event::Delayed).judges_ends());
    assert!(boxed_suboperation(saved, |_| Event::Delayed).judges_ends());
}

#[test]
fn net_key_checked() {
    // The net handle's answer only spares the key check; an unchecked key is built here.
    let minted = linked_token();
    for checked in [true, false] {
        let mut operation = decoding(&minted, RevocationCheck::Skipped);
        operation.checks.keys = IssuerKeys::Net;
        let Ok(Next::Call(IoCall::Effect(effect))) = operation.first() else {
            panic!("expected the issuer key check");
        };
        let key = minted.realm_id.0;
        assert_eq!(*effect, Effect::Net(NetEffect::IssuerKey { key }));
        let answer = IoResult::Event(Box::new(Event::Net(NetEvent::IssuerKey(checked))));
        assert!(matches!(
            operation.next(answer),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let Ok(Next::Done(claims)) = operation.next(owner_answer(Some(minted.local))) else {
            panic!("expected the claims");
        };
        assert_eq!(claims.via, Some(minted.via.to_string()));
    }
}

#[test]
fn cutoff_denies_ids() {
    // A cutoff of the user, of its sessions or of the linked login ends the session.
    use aruna_core::auth::{session_cutoff_hash, user_cutoff_hash};
    let minted = linked_token();
    for token_hash in [
        user_cutoff_hash(&minted.via),
        user_cutoff_hash(&minted.local),
        session_cutoff_hash(&minted.local),
    ] {
        let mut config = RealmConfigDocument::new(minted.realm_id, Vec::new(), 2);
        config.revoked_tokens.push(TokenRevocation {
            token_hash,
            expires_at: aruna_core::auth::user_cutoff_expiry(minted.now + 1),
        });
        let mut operation = decoding(&minted, RevocationCheck::Realm);
        assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
        assert!(matches!(
            operation.next(account_rows(&config)),
            Err(ArunaBearerError::TokenRevoked)
        ));
    }
}

/// Stores the row of `user_id`, switched off when `off`.
async fn store_account(context: &DriverContext, user_id: UserId, via: Option<UserId>, off: bool) {
    let mark = off.then(|| (DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string()));
    let user = User {
        user_id,
        name: "member".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: via.into_iter().collect(),
        attributes: mark.into_iter().collect(),
    };
    let row = user.to_bytes(&actor(user_id.realm_id)).unwrap();
    let key = user_id.to_bytes().to_vec();
    write_value(&context.storage_handle, USER_KEYSPACE, key, row).await;
}

// A node that missed a ban can issue a login after its cutoff. The status of the account refuses
// that login, and an account without a row here passes.
#[tokio::test]
async fn banned_login_refused() {
    let context = memory_context();
    let minted = minted_at(aruna_core::time::unix_timestamp_millis() / 1000);
    let config = RealmConfigDocument::new(minted.realm_id, Vec::new(), 2);
    let row = config.to_bytes(&actor(minted.realm_id)).unwrap();
    let key = minted.realm_id.as_bytes().to_vec();
    write_value(&context.storage_handle, REALM_CONFIG_KEYSPACE, key, row).await;
    let plain = token_at(minted.now, 13, minted.local, None);
    let decode = |token: &str| {
        let mut decode = decoding(&minted, RevocationCheck::Realm);
        decode.token = token.to_string();
        drive(decode, &context)
    };
    assert!(decode(&plain).await.is_ok(), "an account not known here");

    let claims = BTreeSet::from([minted.local]);
    let row = postcard::to_allocvec(&claims).unwrap();
    let key = alias_claims_key(&minted.via);
    write_value(&context.storage_handle, FEDERATION_KEYSPACE, key, row).await;
    for (off, refused) in [(false, None), (true, Some(ArunaBearerError::TokenRevoked))] {
        store_account(&context, minted.local, Some(minted.via), off).await;
        for token in [&plain, &minted.token] {
            assert_eq!(decode(token).await.err(), refused);
        }
    }
}

#[test]
fn listed_hash_revoked() {
    let minted = linked_token();
    let hashes = BTreeSet::from([bearer_token_hash(&minted.token)]);
    let mut operation = decoding(&minted, RevocationCheck::Listed(hashes));
    assert!(matches!(
        operation.first(),
        Err(ArunaBearerError::TokenRevoked)
    ));
}

#[test]
fn foreign_link_refused() {
    // Only the realm this node serves opens a federated session, so its link is never read.
    let minted = linked_token();
    let mut operation = decoding(&minted, RevocationCheck::Skipped);
    operation.checks.linked_realm = None;
    assert!(matches!(
        operation.first(),
        Err(ArunaBearerError::RealmNotTrusted)
    ));
}

fn realm_of(seed: u8) -> RealmId {
    let key = SigningKey::from_bytes(&[seed; 32]);
    RealmId::from_bytes(key.verifying_key().to_bytes())
}

/// A token the realm of `seed` signed for `user_id`, with a session of `kind` when given.
fn realm_token(seed: u8, user_id: UserId, kind: Option<SessionKind>) -> String {
    token_at(FIXED_NOW, seed, user_id, kind)
}

fn token_at(now: u64, seed: u8, user_id: UserId, kind: Option<SessionKind>) -> String {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let session = kind.map(|kind| SessionRef {
        sid: ulid::Ulid::from_bytes([3; 16]).to_string(),
        kind,
        name: None,
        via: None,
    });
    let config = CreateTokenConfig {
        time: now,
        expiry: Some(now + 600),
        user_id,
        realm_id: realm_of(seed),
        node_capabilities: NodeCapabilities::management_node(key).unwrap(),
        session,
        restrictions: None,
    };
    mint_token(&config, ulid::Ulid::from_bytes([4; 16])).unwrap()
}

/// Decodes `token` on a node of `local` that trusts `local` and `other`.
fn decode_on(token: &str, local: RealmId, other: RealmId) -> DecodeTokenOperation {
    let checks = TokenChecks {
        trust: IssuerTrust::Listed(HashSet::from([local, other])),
        revocation: RevocationCheck::Realm,
        linked_realm: Some(local),
        keys: IssuerKeys::Uncached,
    };
    let mut operation = DecodeTokenOperation::new(token, checks);
    operation.stamp(FIXED_NOW * 1000);
    operation
}

#[test]
fn foreign_federation_refused() {
    // A second trusted realm may not open a federated session for a user of this realm.
    let (local, other) = (realm_of(13), realm_of(15));
    let user = UserId::local(ulid::Ulid::from_bytes([1; 16]), local);
    let token = realm_token(15, user, Some(SessionKind::Federated));
    let mut operation = decode_on(&token, local, other);
    assert_eq!(operation.first(), Err(ArunaBearerError::RealmNotTrusted));
}

#[test]
fn local_federation_decodes() {
    // This realm's own federated session of a foreign user still passes its revocation check.
    let (local, other) = (realm_of(13), realm_of(15));
    let foreign = UserId::new(ulid::Ulid::from_bytes([1; 16]), other);
    let token = realm_token(13, foreign, Some(SessionKind::Federated));
    let mut operation = decode_on(&token, local, other);
    assert_eq!(
        operation.first(),
        Ok(Next::Call(account_call(local, &foreign)))
    );
    let config = RealmConfigDocument::new(local, Vec::new(), 2);
    let Ok(Next::Done(claims)) = operation.next(account_rows(&config)) else {
        panic!("expected the claims");
    };
    assert_eq!(claims.sub, foreign.to_string());
    assert_eq!(claims.session_kind, Some(SessionKind::Federated));
}

#[test]
fn foreign_token_accepted() {
    // An ordinary token of a second trusted realm is judged by that realm's config as before.
    let (local, other) = (realm_of(13), realm_of(15));
    let user = UserId::local(ulid::Ulid::from_bytes([1; 16]), other);
    for kind in [None, Some(SessionKind::Portal)] {
        let token = realm_token(15, user, kind);
        let mut operation = decode_on(&token, local, other);
        assert_eq!(
            operation.first(),
            Ok(Next::Call(account_call(other, &user)))
        );
        let config = RealmConfigDocument::new(other, Vec::new(), 2);
        let Ok(Next::Done(claims)) = operation.next(account_rows(&config)) else {
            panic!("expected the claims");
        };
        assert_eq!(claims.sub, user.to_string());
        assert_eq!(claims.session_kind, kind);
    }
}

#[test]
fn untrusted_skips_net() {
    // An untrusted issuer never reaches the net handle's key cache.
    let minted = linked_token();
    let mut operation = decoding(&minted, RevocationCheck::Skipped);
    operation.checks.trust = IssuerTrust::Listed(HashSet::new());
    operation.checks.keys = IssuerKeys::Net;
    assert_eq!(operation.first(), Err(ArunaBearerError::RealmNotTrusted));
}

#[test]
fn stored_trust_read() {
    // Without a readable list no realm is trusted.
    let minted = linked_token();
    let mut operation = decoding(&minted, RevocationCheck::Skipped);
    operation.checks.trust = IssuerTrust::Stored;
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        operation.next(absent()),
        Err(ArunaBearerError::RealmNotTrusted)
    ));
}

#[test]
fn debug_hides_token() {
    let minted = linked_token();
    let printed = format!("{:?}", decoding(&minted, RevocationCheck::Skipped));
    assert!(!printed.contains(&minted.token));
}
