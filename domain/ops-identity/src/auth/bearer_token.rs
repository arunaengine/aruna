//! Decodes and validates bearer tokens, checking revocation and caching issuer keys.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::error::ArunaBearerError;
use crate::document_repository::read_row;
use aruna_core::auth::{
    LASTING_GRANT_SECS, REALMS_LIST_KEY, REVOCATION_GRACE_SECS, bearer_token_hash,
    valid_token_lifetime,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::keyspaces::{API_STATE_KEYSPACE, FEDERATION_KEYSPACE, USER_KEYSPACE};
use aruna_core::link::{alias_claims_key, alias_owner};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, SessionKind, TokenClaims};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use base64::Engine;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use jsonwebtoken::dangerous::insecure_decode;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use std::collections::{BTreeSet, HashSet};
use std::str::FromStr;
use tracing::warn;

impl From<IoError> for ArunaBearerError {
    fn from(_: IoError) -> Self {
        Self::RevocationUnavailable
    }
}

/// Whether the realm's replicated revocation set denies this token hash. This is the realm-wide
/// authority; a realm without a config document denies, a failed read is unavailable.
#[derive(Debug, PartialEq)]
pub struct TokenRevokedOperation {
    realm_id: RealmId,
    token_hash: String,
    now_ms: u64,
}

impl TokenRevokedOperation {
    pub fn new(realm_id: RealmId, token_hash: &str) -> Self {
        Self {
            realm_id,
            token_hash: token_hash.to_string(),
            now_ms: 0,
        }
    }
}

impl Operation for TokenRevokedOperation {
    type Output = bool;
    type Error = ArunaBearerError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<bool>, ArunaBearerError> {
        Ok(Next::Call(config_call(self.realm_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, ArunaBearerError> {
        let revoked = read_config(result.value()?)?
            .is_none_or(|config| config.token_revoked(&self.token_hash, now_secs(self.now_ms)));
        Ok(Next::Done(revoked))
    }
}

/// The user's cutoff in the realm's replicated revocation set, in Unix seconds.
#[derive(Debug, PartialEq)]
pub struct UserCutoffOperation {
    realm_id: RealmId,
    user_id: UserId,
    now_ms: u64,
    /// Whether the cutoff of the user's bearer tokens is read, which signing out moves too.
    sessions: bool,
}

impl UserCutoffOperation {
    pub fn new(realm_id: RealmId, user_id: &UserId) -> Self {
        Self {
            realm_id,
            user_id: *user_id,
            now_ms: 0,
            sessions: false,
        }
    }

    /// Reads the cutoff of the user's bearer tokens instead of that of every credential.
    pub fn sessions(mut self) -> Self {
        self.sessions = true;
        self
    }
}

impl Operation for UserCutoffOperation {
    type Output = Option<u64>;
    type Error = ArunaBearerError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<Option<u64>>, ArunaBearerError> {
        Ok(Next::Call(config_call(self.realm_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<u64>>, ArunaBearerError> {
        let now = now_secs(self.now_ms);
        let cutoff = read_config(result.value()?)?.and_then(|config| match self.sessions {
            true => config.session_cutoff(&self.user_id, now),
            false => config.user_cutoff(&self.user_id, now),
        });
        Ok(Next::Done(cutoff))
    }
}

/// Whether this realm's replicated record of the account marks it deactivated; an account
/// without a record here, such as a federated one, is not.
#[derive(Debug, PartialEq)]
pub struct AccountDeactivatedOperation {
    user_id: UserId,
}

impl AccountDeactivatedOperation {
    pub fn new(user_id: &UserId) -> Self {
        Self { user_id: *user_id }
    }
}

impl Operation for AccountDeactivatedOperation {
    type Output = bool;
    type Error = ArunaBearerError;

    fn first(&mut self) -> Result<Next<bool>, ArunaBearerError> {
        Ok(Next::Call(aruna_core::rows::read_row(
            USER_KEYSPACE,
            self.user_id.to_bytes(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, ArunaBearerError> {
        Ok(Next::Done(is_off(result.value()?)?))
    }
}

/// Whether the account of this row is deactivated; one without a row here is not.
fn is_off(row: Option<Value>) -> Result<bool, ArunaBearerError> {
    let user = row
        .map(|bytes| User::from_bytes(&bytes))
        .transpose()
        .map_err(|_| ArunaBearerError::RevocationUnavailable)?;
    Ok(user.is_some_and(|user| user.is_deactivated()))
}

/// The local account `via` is linked to: exactly one claim, by an active account that still
/// lists the link without a second login of that realm.
#[derive(Debug, PartialEq)]
struct LinkedOwnerOperation {
    via: UserId,
    owner: Option<UserId>,
}

impl LinkedOwnerOperation {
    fn new(via: UserId) -> Self {
        Self { via, owner: None }
    }
}

impl Operation for LinkedOwnerOperation {
    type Output = Option<UserId>;
    type Error = ArunaBearerError;

    fn first(&mut self) -> Result<Next<Option<UserId>>, ArunaBearerError> {
        Ok(Next::Call(aruna_core::rows::read_row(
            FEDERATION_KEYSPACE,
            alias_claims_key(&self.via),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<UserId>>, ArunaBearerError> {
        let row = result.value()?;
        let unreadable = |_| ArunaBearerError::RevocationUnavailable;
        let Some(owner) = self.owner else {
            let claims = row
                .map(|bytes| postcard::from_bytes::<BTreeSet<UserId>>(&bytes))
                .transpose()
                .map_err(|_| ArunaBearerError::RevocationUnavailable)?
                .unwrap_or_default();
            let Some(owner) = alias_owner(&claims) else {
                return Ok(Next::Done(None));
            };
            self.owner = Some(owner);
            return Ok(Next::Call(aruna_core::rows::read_row(
                USER_KEYSPACE,
                owner.to_bytes(),
            )));
        };
        let user = row
            .map(|bytes| User::from_bytes(&bytes))
            .transpose()
            .map_err(unreadable)?;
        let active =
            user.is_some_and(|user| !user.is_deactivated() && user.linked_login(&self.via));
        Ok(Next::Done(active.then_some(owner)))
    }
}

fn linked_owner(result: IoResult) -> Result<Option<UserId>, ArunaBearerError> {
    result.child::<Option<UserId>, ArunaBearerError>()?
}

/// Whether a token still authorizes `user_id`, as the request checks did: not expired, not
/// revoked, issued after any cutoff of the user or of the linked login, and that link still
/// resolving to the user. A failed read is reported as unavailable, never as a verdict.
#[derive(Debug, PartialEq)]
pub struct GrantValidOperation {
    grant: TokenGrant,
    user_id: UserId,
    now_ms: u64,
    via_valid: bool,
    /// Whether the token's own lifetime is left out, as for a job it admitted.
    lasting: bool,
}

impl GrantValidOperation {
    pub fn new(grant: &TokenGrant, user_id: &UserId) -> Self {
        Self {
            grant: grant.clone(),
            user_id: *user_id,
            now_ms: 0,
            via_valid: false,
            lasting: false,
        }
    }

    /// Checks revocation, the cutoff of all access and the linked login. The cutoff that a sign-out
    /// moves when the revocation list is full ends no job. A job outlives its token by at most
    /// [`LASTING_GRANT_SECS`], the time its revocation and cutoff entries stay live.
    pub fn lasting(mut self) -> Self {
        self.lasting = true;
        self
    }
}

impl Operation for GrantValidOperation {
    type Output = bool;
    type Error = ArunaBearerError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn judges_ends(&self) -> bool {
        true
    }

    fn first(&mut self) -> Result<Next<bool>, ArunaBearerError> {
        let grace = if self.lasting { LASTING_GRANT_SECS } else { 0 };
        if now_secs(self.now_ms) > self.grant.expires_at_secs.saturating_add(grace) {
            return Ok(Next::Done(false));
        }
        Ok(Next::Call(config_call(self.grant.issuer)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, ArunaBearerError> {
        if self.via_valid {
            let owner = linked_owner(result)?;
            return Ok(Next::Done(owner == Some(self.user_id)));
        }
        let Some(config) = read_config(result.value()?)? else {
            return Ok(Next::Done(false));
        };
        let now = now_secs(self.now_ms);
        let issued = self.grant.issued_at_secs;
        let cut = |user: &UserId| {
            let cutoff = match self.lasting {
                true => config.user_cutoff(user, now),
                false => config.session_cutoff(user, now),
            };
            cutoff.is_some_and(|at| issued < at)
        };
        if config.token_revoked(&self.grant.token_hash, now) || cut(&self.user_id) {
            return Ok(Next::Done(false));
        }
        let Some(via) = self.grant.via else {
            return Ok(Next::Done(true));
        };
        if cut(&via) {
            return Ok(Next::Done(false));
        }
        self.via_valid = true;
        Ok(Next::Call(IoCall::child(LinkedOwnerOperation::new(via))))
    }
}

/// Which realms' tokens this node accepts.
#[derive(Clone, Debug, PartialEq)]
pub enum IssuerTrust {
    Listed(HashSet<RealmId>),
    /// The trusted realm list stored on this node; an unreadable list trusts no realm.
    Stored,
}

/// How a token's revocation state is judged.
#[derive(Clone, Debug, PartialEq)]
pub enum RevocationCheck {
    /// The issuing realm's replicated config decides, with its user cutoffs.
    Realm,
    /// These token hashes are revoked; no cutoffs apply.
    Listed(BTreeSet<String>),
    /// Nothing counts as revoked, so a revocation can still read the token's claims.
    Skipped,
}

/// What a node checks a bearer token against.
#[derive(Clone, Debug, PartialEq)]
pub struct TokenChecks {
    pub trust: IssuerTrust,
    pub revocation: RevocationCheck,
    /// The realm this node serves: only it resolves linked logins and opens federated sessions.
    pub linked_realm: Option<RealmId>,
    pub keys: IssuerKeys,
}

/// Where a trusted issuer's decoding key comes from.
#[derive(Clone, Debug, PartialEq)]
pub enum IssuerKeys {
    /// Built again for every token.
    Uncached,
    /// Checked once and kept by the net handle.
    Net,
}

type DecodeTurn = Result<Next<TokenClaims>, ArunaBearerError>;

/// Verifies a bearer token and answers its claims when it is still valid. The operation never
/// prints the token.
#[derive(PartialEq)]
pub struct DecodeTokenOperation {
    token: String,
    checks: TokenChecks,
    now_ms: u64,
    stage: DecodeStage,
    claims: Option<TokenClaims>,
}

#[derive(PartialEq)]
enum DecodeStage {
    Trust,
    /// Waits for the net handle's answer on this issuer key of a trusted realm.
    Key([u8; 32], RealmId),
    /// Waits for the issuing realm's config and the account of the token's user.
    Config(RealmId),
    /// Waits for the owner of the linked login, which must be this user.
    Link(UserId),
}

impl Operation for DecodeTokenOperation {
    type Output = TokenClaims;
    type Error = ArunaBearerError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn judges_ends(&self) -> bool {
        true
    }

    fn first(&mut self) -> DecodeTurn {
        match self.checks.trust.clone() {
            IssuerTrust::Listed(trusted) => self.verify(trusted),
            IssuerTrust::Stored => Ok(Next::Call(aruna_core::rows::read_row(
                API_STATE_KEYSPACE,
                REALMS_LIST_KEY,
            ))),
        }
    }

    fn next(&mut self, result: IoResult) -> DecodeTurn {
        match self.stage {
            DecodeStage::Trust => {
                let trusted = stored_realms(result.value());
                self.verify(trusted)
            }
            DecodeStage::Key(bytes, realm) => {
                // A key the net handle has not checked is built here, which rejects a bad one.
                let key = match checked_key(result) {
                    true => DecodingKey::from_ed_der(&bytes),
                    false => raw_decoding_key(bytes)?,
                };
                self.check_signed(&key, Ok(realm))
            }
            DecodeStage::Config(realm) => {
                let [config, account] = aruna_core::rows::values(result)?;
                let claims = self.config_read(realm, read_config(config)?)?;
                // A node that missed a ban issues logins after its cutoff; the status ends them.
                match is_off(account)? {
                    true => Err(ArunaBearerError::TokenRevoked),
                    false => Ok(claims),
                }
            }
            DecodeStage::Link(user) => {
                let owner = linked_owner(result)?;
                let claims = self.claims.take().ok_or(ArunaBearerError::TokenRevoked)?;
                match owner == Some(user) {
                    true => Ok(Next::Done(claims)),
                    false => Err(ArunaBearerError::TokenRevoked),
                }
            }
        }
    }
}

impl DecodeTokenOperation {
    pub fn new(token: &str, checks: TokenChecks) -> Self {
        Self {
            token: token.to_string(),
            checks,
            now_ms: 0,
            stage: DecodeStage::Trust,
            claims: None,
        }
    }

    /// Finds the issuer key, then checks the signature, the claims and the revocation state.
    fn verify(&mut self, trusted: HashSet<RealmId>) -> DecodeTurn {
        let unverified = insecure_decode::<TokenClaims>(&self.token)?.claims;
        let issuer = match (
            unverified.issuer_pubkey.as_deref(),
            unverified.delegation_signature.is_some(),
        ) {
            (Some(issuer_pubkey), true) => issuer_pubkey,
            _ => &unverified.iss,
        };
        // Only trusted realm or delegated issuers may reach the net handle's bounded key cache;
        // untrusted issuers are verified with an ephemeral key that is discarded. The payload
        // is the one the signature covers, so its trust is judged once, here.
        let trust = issuer_trusted(&trusted, &unverified);
        let key = match (&self.checks.keys, &trust) {
            (IssuerKeys::Net, Ok(realm)) => {
                let key = issuer_bytes(issuer)?;
                self.stage = DecodeStage::Key(key, *realm);
                let check = Effect::Net(NetEffect::IssuerKey { key });
                return Ok(Next::Call(IoCall::Effect(Box::new(check))));
            }
            _ => bearer_decoding_key(issuer)?,
        };
        self.check_signed(&key, trust)
    }

    /// Checks the signature with `key`, then the claims, the issuer `trust` and the revocation
    /// state. The issuing realm is judged, so a foreign token meets its origin's revocations.
    fn check_signed(
        &mut self,
        key: &DecodingKey,
        trust: Result<RealmId, ArunaBearerError>,
    ) -> DecodeTurn {
        let mut validation = Validation::new(Algorithm::EdDSA);
        // The library would judge expiry by the host clock; the claims are judged at the stamp.
        validation.validate_exp = false;
        let claims = decode::<TokenClaims>(&self.token, key, &validation)?.claims;
        token_lifetime(now_secs(self.now_ms), &claims)?;
        let realm = trust?;
        // A trusted foreign realm never speaks for a user here; federated sessions are local.
        let federated = claims.session_kind == Some(SessionKind::Federated);
        if federated && self.checks.linked_realm != Some(realm) {
            return Err(ArunaBearerError::RealmNotTrusted);
        }
        match &self.checks.revocation {
            RevocationCheck::Realm => {
                let (user, _) = token_users(&claims)?;
                self.claims = Some(claims);
                self.stage = DecodeStage::Config(realm);
                Ok(Next::Call(account_call(realm, &user)))
            }
            RevocationCheck::Listed(hashes) if hashes.contains(&bearer_token_hash(&self.token)) => {
                Err(ArunaBearerError::TokenRevoked)
            }
            _ => {
                let users = token_users(&claims)?;
                self.check_link(claims, realm, users)
            }
        }
    }

    /// Applies the issuing realm's revocations and the cutoffs of both ids.
    fn config_read(&mut self, realm: RealmId, config: Option<RealmConfigDocument>) -> DecodeTurn {
        let claims = self
            .claims
            .take()
            .ok_or(ArunaBearerError::RevocationUnavailable)?;
        let config = config.ok_or(ArunaBearerError::TokenRevoked)?;
        let now = now_secs(self.now_ms);
        if config.token_revoked(&bearer_token_hash(&self.token), now) {
            return Err(ArunaBearerError::TokenRevoked);
        }
        let cut = |user: &UserId| {
            (config.session_cutoff(user, now)).is_some_and(|cutoff| claims.iat < cutoff)
        };
        let (user, via) = token_users(&claims)?;
        if cut(&user) || via.as_ref().is_some_and(cut) {
            return Err(ArunaBearerError::TokenRevoked);
        }
        self.check_link(claims, realm, (user, via))
    }

    /// A linked login lives only while its link still resolves to the token's user.
    fn check_link(
        &mut self,
        claims: TokenClaims,
        realm: RealmId,
        (user, via): (UserId, Option<UserId>),
    ) -> DecodeTurn {
        let Some(via) = via else {
            return Ok(Next::Done(claims));
        };
        if self.checks.linked_realm != Some(realm) {
            return Err(ArunaBearerError::TokenRevoked);
        }
        self.claims = Some(claims);
        self.stage = DecodeStage::Link(user);
        Ok(Next::Call(IoCall::child(LinkedOwnerOperation::new(via))))
    }
}

impl std::fmt::Debug for DecodeTokenOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodeTokenOperation")
            .finish_non_exhaustive()
    }
}

/// The token's user and its linked login.
fn token_users(claims: &TokenClaims) -> Result<(UserId, Option<UserId>), ArunaBearerError> {
    let via = claims.via.as_deref().map(UserId::from_string).transpose()?;
    Ok((UserId::from_string(&claims.sub)?, via))
}

fn config_call(realm_id: RealmId) -> IoCall {
    IoCall::Read(vec![read_row(&DocumentTarget::RealmConfig { realm_id })])
}

/// The realm config and the row of `user` in one call, as every request makes it.
fn account_call(realm_id: RealmId, user: &UserId) -> IoCall {
    let config = read_row(&DocumentTarget::RealmConfig { realm_id });
    IoCall::Read(vec![config, (USER_KEYSPACE, user.to_bytes().into())])
}

/// The realm config of a read; `None` when the realm has none here.
fn read_config(value: Option<Value>) -> Result<Option<RealmConfigDocument>, ArunaBearerError> {
    value
        .map(|bytes| RealmConfigDocument::from_bytes(&bytes))
        .transpose()
        .map_err(|error| {
            warn!(error = %error, "Failed to decode realm config for token checks");
            ArunaBearerError::RevocationUnavailable
        })
}

fn now_secs(now_ms: u64) -> u64 {
    now_ms / 1000
}

/// The stored trusted realm list; a failed read or an undecodable list trusts no realm.
fn stored_realms(row: Result<Option<Value>, IoError>) -> HashSet<RealmId> {
    let realms = row.map_err(|error| error.to_string()).and_then(|row| {
        row.map(|bytes| postcard::from_bytes(&bytes).map_err(|error| error.to_string()))
            .transpose()
    });
    match realms {
        Ok(realms) => realms.unwrap_or_default(),
        Err(error) => {
            warn!(error = %error, "Failed to read metadata trusted realms state");
            HashSet::new()
        }
    }
}

fn issuer_realm(claims: &TokenClaims) -> Result<RealmId, ArunaBearerError> {
    RealmId::from_base64(&claims.iss).map_err(|_| ArunaBearerError::InvalidIssuerKey)
}

/// The auth context of validated claims.
pub fn claims_auth(claims: TokenClaims) -> Result<AuthContext, ArunaBearerError> {
    Ok(claims.try_into()?)
}

/// The issuing realm when it is trusted and a delegated issuer carries its realm's signature.
fn issuer_trusted(
    trusted: &HashSet<RealmId>,
    claims: &TokenClaims,
) -> Result<RealmId, ArunaBearerError> {
    let realm = issuer_realm(claims)?;
    if !trusted.contains(&realm) {
        return Err(ArunaBearerError::RealmNotTrusted);
    }
    match (&claims.delegation_signature, &claims.issuer_pubkey) {
        (Some(delegation_signature), Some(issuer_pubkey)) => {
            verify_realm_delegation(realm, issuer_pubkey, delegation_signature)?;
        }
        (None, None) => {}
        (_, _) => return Err(ArunaBearerError::InvalidServerToken),
    }
    Ok(realm)
}

/// Judges verified claims at `now`: their lifetime, and that a trusted realm issued them.
pub fn validate_bearer_claims(
    trusted: &HashSet<RealmId>,
    now: u64,
    claims: &TokenClaims,
) -> Result<(), ArunaBearerError> {
    token_lifetime(now, claims)?;
    issuer_trusted(trusted, claims).map(drop)
}

/// Judges the lifetime of verified claims at `now`.
fn token_lifetime(now: u64, claims: &TokenClaims) -> Result<(), ArunaBearerError> {
    if now > claims.exp {
        return Err(ArunaBearerError::Expired);
    }
    // Judge the signed lifetime so ageing and a future `iat` cannot evade the revocation bound.
    if !valid_token_lifetime(claims.iat, claims.exp)
        || claims.iat.saturating_sub(now) > REVOCATION_GRACE_SECS
    {
        return Err(ArunaBearerError::LifetimeTooLong);
    }
    Ok(())
}

/// Checks that `realm`, whose id is its public key, signed the delegated issuer key.
fn verify_realm_delegation(
    realm: RealmId,
    issuer_pubkey: &str,
    delegation_signature: &str,
) -> Result<(), ArunaBearerError> {
    let realm_verifying_key = VerifyingKey::from_bytes(realm.as_bytes())?;
    let signature = Signature::from_str(delegation_signature)?;
    realm_verifying_key.verify(issuer_pubkey.as_bytes(), &signature)?;
    Ok(())
}

pub fn bearer_decoding_key(issuer_pubkey: &str) -> Result<DecodingKey, ArunaBearerError> {
    raw_decoding_key(issuer_bytes(issuer_pubkey)?)
}

fn issuer_bytes(issuer_pubkey: &str) -> Result<[u8; 32], ArunaBearerError> {
    (base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(issuer_pubkey)?)
        .try_into()
        .map_err(|_| ArunaBearerError::InvalidIssuerKey)
}

/// The decoding key of a checked Ed25519 point; the library's key is its raw 32 bytes.
fn raw_decoding_key(issuer_pubkey: [u8; 32]) -> Result<DecodingKey, ArunaBearerError> {
    VerifyingKey::from_bytes(&issuer_pubkey)?;
    Ok(DecodingKey::from_ed_der(&issuer_pubkey))
}

// Whether the net handle answered that the issuer key is a checked public key.
fn checked_key(result: IoResult) -> bool {
    let answer = result.event();
    matches!(answer, Ok(Event::Net(NetEvent::IssuerKey(true))))
}

#[cfg(test)]
#[path = "bearer_token_tests.rs"]
mod tests;
