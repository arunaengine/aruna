//! Creates bootstrap and OIDC tokens, recovers the admin secret and inspects a token.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::storage::load;
use aruna_config::settings::{ProcessEnv, extra_ca_env};
use aruna_core::auth::{REALMS_LIST_KEY, bearer_token_hash};
use aruna_core::onboarding::{
    OnboardingMode, OnboardingPurpose, OnboardingSecret, OnboardingSecretRecord,
};
use aruna_core::structs::identity::auth::{Actor, TokenClaims};
use aruna_core::structs::identity::realm::{OidcProviderConfig, RealmId};
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::bearer_token::{
    DecodeTokenOperation, IssuerKeys, IssuerTrust, RevocationCheck, TokenChecks,
};
use aruna_ops_identity::auth::create_token::{CreateTokenConfig, CreateTokenOperation};
use aruna_ops_identity::auth::error::ArunaBearerError;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::onboarding::consume_secret::{ConsumeSecretInput, ConsumeSecretOperation};
use aruna_ops_identity::onboarding::inspect_secret::{InspectSecretInput, InspectSecretOperation};
use aruna_ops_identity::onboarding::recover_admin::{RecoverInitialInput, RecoverInitialOperation};
use aruna_ops_identity::realm::claim_admin::{
    ClaimInitialError, ClaimInitialInput, ClaimInitialOperation, ClaimInitialResult,
};
use aruna_ops_identity::users::oidc_user::{ResolveOidcInput, ResolveOidcOperation};
use aruna_ops_work::node::api_state::LoadStateOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_wire::users::{GetTokenResponse, RegisterUserRequest, RegisterUserResponse};
use jsonwebtoken::dangerous::insecure_decode;
use rand::Rng;
use reqwest::{Certificate, Client};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use ulid::Ulid;

pub async fn create_bootstrap_token(
    oidc_username: String,
    oidc_password: String,
    oidc_scope: String,
    bootstrap_secret: String,
) -> Result<String, CliError> {
    if load_oidc_providers()?.is_empty() {
        return create_direct_token(bootstrap_secret).await;
    }

    let oidc_token = create_oidc_token(oidc_username, oidc_password, oidc_scope, true).await?;
    let aruna_base_url = format!("http://{}", load_http_addr()?);

    exchange_bootstrap_token(
        &trusted_client()?,
        &aruna_base_url,
        &oidc_token,
        bootstrap_secret,
    )
    .await
}

/// Mint a fresh initial-administrator onboarding secret on this node's storage
/// so an operator can recover admin access when the original secret is lost.
pub async fn recover_initial_admin() -> Result<String, CliError> {
    let (config, storage_handle) = load().await?;
    let driver_ctx = DriverContext::storage_and_tasks(storage_handle);

    let mut secret_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut secret_bytes);
    let onboarding_secret = OnboardingSecret {
        seed_url: format!("http://{}", config.http_socket_addr),
        enrollment_id: Ulid::generate(),
        secret: secret_bytes,
        mode: OnboardingMode::Server,
        realm_id: config.realm_id,
        purpose: OnboardingPurpose::InitialAdministrator,
    };
    let record = OnboardingSecretRecord {
        enrollment_id: onboarding_secret.enrollment_id,
        secret_hash: onboarding_secret.secret_hash(),
        mode: OnboardingMode::Server,
        purpose: OnboardingPurpose::InitialAdministrator,
        expires_at: u64::MAX,
        claimed_node_id: None,
    };
    drive(
        RecoverInitialOperation::new(RecoverInitialInput { record }),
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;

    Ok(onboarding_secret.encode()?)
}

pub async fn create_oidc_token(
    username: String,
    password: String,
    scope: String,
    oidc_only: bool,
) -> Result<String, CliError> {
    let provider = load_oidc_providers()?
        .into_iter()
        .next()
        .ok_or_else(|| CliError::OidcNotFound("No OIDC configured".to_string()))?;

    let client = trusted_client()?;
    let oidc_token = request_oidc_token(&client, &provider, &username, &password, &scope).await?;
    if !oidc_only {
        let aruna_base_url = format!("http://{}", load_http_addr()?);
        exchange_oidc_token(&client, &aruna_base_url, &oidc_token).await
    } else {
        Ok(oidc_token)
    }
}

/// A client that trusts the extra CA certificates of the settings beside the system list.
fn trusted_client() -> Result<Client, CliError> {
    let roots = extra_ca_env(&ProcessEnv).map_err(Box::new)?;
    let builder = Client::builder().tls_certs_merge(roots.parsed(Certificate::from_der)?);
    Ok(builder.build()?)
}

pub async fn view_token(token: String) -> Result<String, CliError> {
    let (config, storage_handle) = load().await?;

    let driver_ctx = Arc::new(DriverContext::storage_only(storage_handle));
    let validation_state = DoctorValidationState::load(driver_ctx.as_ref(), config.realm_id).await;
    let token_view = build_token_view(&token, &validation_state, driver_ctx.as_ref()).await?;

    Ok(serde_json::to_string_pretty(&token_view)?)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TokenView {
    pub claims: TokenClaims,
    pub is_blacklisted: bool,
    pub valid: Valid,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Valid {
    True,
    False { reason: String },
}

#[derive(Debug, Deserialize)]
struct OidcDiscoveryDocument {
    token_endpoint: String,
}

#[derive(Debug, Deserialize)]
struct OidcTokenResponse {
    access_token: String,
    #[serde(default)]
    id_token: Option<String>,
}

#[derive(Debug, Default)]
struct DoctorValidationState {
    revoked_token_hashes: HashSet<String, ahash::RandomState>,
    trusted_realms: HashSet<RealmId, ahash::RandomState>,
    /// The realm this node serves, which opens federated sessions and resolves linked logins.
    linked_realm: Option<RealmId>,
}

impl DoctorValidationState {
    async fn load(driver_ctx: &DriverContext, linked_realm: RealmId) -> Self {
        let mut revoked_token_hashes = HashSet::<String, ahash::RandomState>::default();
        let realms =
            LoadStateOperation::<HashSet<RealmId, ahash::RandomState>>::new(REALMS_LIST_KEY);
        let trusted_realms = drive(realms, driver_ctx)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        // The replicated realm config is the only revocation authority.
        for realm_id in &trusted_realms {
            if let Ok(config) = drive(GetConfigOperation::new(*realm_id), driver_ctx).await {
                let now = aruna_clock::unix_timestamp_secs();
                revoked_token_hashes.extend(
                    config
                        .revoked_tokens
                        .into_iter()
                        .filter(|entry| entry.expires_at >= now)
                        .map(|entry| entry.token_hash),
                );
            }
        }

        Self {
            revoked_token_hashes,
            trusted_realms,
            linked_realm: Some(linked_realm),
        }
    }

    fn is_token_blacklisted(&self, token: &str) -> bool {
        self.revoked_token_hashes
            .contains(&bearer_token_hash(token))
    }
}

impl DoctorValidationState {
    /// Verifies `token` as the node does: the issuing realm's config in `driver_ctx` decides its
    /// revocation and the cutoffs of both ids, and a linked login is resolved from the stored link.
    async fn decode(
        &self,
        token: &str,
        driver_ctx: &DriverContext,
    ) -> Result<TokenClaims, ArunaBearerError> {
        let checks = TokenChecks {
            trust: IssuerTrust::Listed(self.trusted_realms.iter().copied().collect()),
            revocation: RevocationCheck::Realm,
            linked_realm: self.linked_realm,
            keys: IssuerKeys::Uncached,
        };
        drive(DecodeTokenOperation::new(token, checks), driver_ctx).await
    }
}

async fn create_direct_token(bootstrap_secret: String) -> Result<String, CliError> {
    let (config, storage_handle) = load().await?;
    let driver_ctx = DriverContext::storage_and_tasks(storage_handle);

    let onboarding_secret = OnboardingSecret::decode(&bootstrap_secret)?;
    if onboarding_secret.realm_id != config.realm_id {
        return Err(std::io::Error::other("bootstrap secret is not bound to this realm").into());
    }
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let user_id = UserId::local(Ulid::generate(), config.realm_id);
    let inspected = drive(
        InspectSecretOperation::new(InspectSecretInput {
            enrollment_id: onboarding_secret.enrollment_id,
            secret_hash: onboarding_secret.secret_hash(),
            node_id: user_id.to_string(),
            now,
        }),
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;
    if inspected.purpose != OnboardingPurpose::InitialAdministrator {
        return Err(std::io::Error::other(
            "bootstrap secret is not an initial administrator secret",
        )
        .into());
    }

    drive(
        ConsumeSecretOperation::new(ConsumeSecretInput {
            enrollment_id: onboarding_secret.enrollment_id,
            secret_hash: onboarding_secret.secret_hash(),
            node_id: user_id.to_string(),
            now,
        }),
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;

    let actor = Actor {
        node_id: config.node_id,
        user_id,
        realm_id: config.realm_id,
    };
    let user = drive(
        ResolveOidcOperation::new(ResolveOidcInput {
            actor: actor.clone(),
            issuer: "aruna-local-bootstrap".to_string(),
            subject_id: onboarding_secret.enrollment_id.to_string(),
            name: "local-admin".to_string(),
            user_id,
            email_hash: None,
            email: None,
            create_new: false,
        }),
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;

    let claim_result = drive(
        ClaimInitialOperation::new(ClaimInitialInput {
            actor: Actor {
                user_id: user.user_id,
                ..actor
            },
        }),
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?;
    if matches!(claim_result, ClaimInitialResult::AlreadyClaimed) {
        return Err(std::io::Error::other(
            ClaimInitialError::AdministratorAlreadyClaimed.to_string(),
        )
        .into());
    }

    let token = drive(
        CreateTokenOperation::new(CreateTokenConfig {
            time: now,
            expiry: None,
            user_id: user.user_id,
            realm_id: config.realm_id,
            node_capabilities: config.node_capabilities,

            session: None,
            restrictions: None,
        })?,
        &driver_ctx,
    )
    .await
    .map_err(|err| std::io::Error::other(err.to_string()))?
    .expose()
    .to_string();

    Ok(token)
}

fn load_http_addr() -> Result<SocketAddr, CliError> {
    let _ = dotenvy::dotenv();
    Ok(SocketAddr::from_str(&dotenvy::var("SOCKET_ADDRESS")?)?)
}

fn load_oidc_providers() -> Result<Vec<OidcProviderConfig>, CliError> {
    let _ = dotenvy::dotenv();
    let Some(provider_ids) = dotenvy::var("OIDC_PROVIDER_IDS").ok() else {
        return Ok(Vec::new());
    };

    provider_ids
        .split(',')
        .map(str::trim)
        .filter(|provider_id| !provider_id.is_empty())
        .map(|provider_id: &str| {
            let env_prefix = provider_id.to_ascii_uppercase().replace('-', "_");
            Ok(OidcProviderConfig {
                id: provider_id.to_string(),
                issuer: dotenvy::var(format!("OIDC_{env_prefix}_ISSUER"))?,
                audience: dotenvy::var(format!("OIDC_{env_prefix}_AUDIENCE"))?,
                discovery_url: dotenvy::var(format!("OIDC_{env_prefix}_DISCOVERY_URL"))?,
            })
        })
        .collect()
}

async fn request_oidc_token(
    client: &Client,
    provider: &OidcProviderConfig,
    username: &str,
    password: &str,
    scope: &str,
) -> Result<String, CliError> {
    let discovery = client
        .get(&provider.discovery_url)
        .send()
        .await?
        .error_for_status()?
        .json::<OidcDiscoveryDocument>()
        .await?;

    let response = client
        .post(discovery.token_endpoint)
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(password_grant_body(
            &provider.audience,
            username,
            password,
            scope,
        ))
        .send()
        .await?
        .error_for_status()?
        .json::<OidcTokenResponse>()
        .await?;

    Ok(response.id_token.unwrap_or(response.access_token))
}

async fn exchange_oidc_token(
    client: &Client,
    aruna_base_url: &str,
    oidc_token: &str,
) -> Result<String, CliError> {
    // This returns a user if it already exists
    let _response = client
        .post(format!("{aruna_base_url}/api/v1/access/users/register"))
        .bearer_auth(oidc_token)
        .json(&RegisterUserRequest {
            onboarding_secret: None,
            create_new: false,
            access_token: None,
        })
        .send()
        .await?
        .error_for_status()?
        .json::<RegisterUserResponse>()
        .await?;

    let response = client
        .get(format!("{aruna_base_url}/api/v1/access/token"))
        .bearer_auth(oidc_token)
        .send()
        .await?
        .error_for_status()?
        .json::<GetTokenResponse>()
        .await?;

    Ok(response.token)
}

async fn exchange_bootstrap_token(
    client: &Client,
    aruna_base_url: &str,
    oidc_token: &str,
    onboarding_secret: String,
) -> Result<String, CliError> {
    let _response = client
        .post(format!("{aruna_base_url}/api/v1/access/users/register"))
        .bearer_auth(oidc_token)
        .json(&RegisterUserRequest {
            onboarding_secret: Some(onboarding_secret),
            create_new: false,
            access_token: None,
        })
        .send()
        .await?
        .error_for_status()?
        .json::<RegisterUserResponse>()
        .await?;

    let response = client
        .get(format!("{aruna_base_url}/api/v1/access/token"))
        .bearer_auth(oidc_token)
        .send()
        .await?
        .error_for_status()?
        .json::<GetTokenResponse>()
        .await?;
    Ok(response.token)
}

async fn build_token_view(
    token: &str,
    validation_state: &DoctorValidationState,
    driver_ctx: &DriverContext,
) -> Result<TokenView, CliError> {
    let unvalidated_claims = insecure_decode::<TokenClaims>(token)?;
    let valid = match validation_state.decode(token, driver_ctx).await {
        Ok(_) => Valid::True,
        Err(err) => Valid::False {
            reason: err.to_string(),
        },
    };

    Ok(TokenView {
        claims: unvalidated_claims.claims,
        is_blacklisted: validation_state.is_token_blacklisted(token),
        valid,
    })
}

fn url_encode_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char)
            }
            b' ' => encoded.push('+'),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn password_grant_body(client_id: &str, username: &str, password: &str, scope: &str) -> String {
    [
        ("grant_type", "password"),
        ("client_id", client_id),
        ("username", username),
        ("password", password),
        ("scope", scope),
    ]
    .into_iter()
    .map(|(key, value)| {
        format!(
            "{}={}",
            url_encode_component(key),
            url_encode_component(value)
        )
    })
    .collect::<Vec<_>>()
    .join("&")
}

#[cfg(test)]
#[path = "tokens_tests.rs"]
mod tests;
