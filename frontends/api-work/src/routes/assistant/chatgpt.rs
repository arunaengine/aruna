//! Runs the ChatGPT device login flow and stores the resulting provider tokens.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{ProviderModel, ensure_enabled, load_provider, save_provider, validate_base_url};
use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs;
use aruna_core::compute::Secret;
use aruna_core::credential_encryption::EncryptedS3Secret;
use aruna_core::structs::assistant_provider::{
    AssistantHeaders, AssistantProvider, AssistantProviderKind, AssistantProviderSecret,
    AssistantProviderStatus,
};
use aruna_ops_work::assistant::provider::CreateProviderOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use base64::Engine;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use ulid::Ulid;
use utoipa::ToSchema;

const CODEX_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const LOGIN_TTL_SECONDS: u64 = 15 * 60;
const REFRESH_AGE_SECONDS: u64 = 8 * 24 * 60 * 60;
/// One request with its whole answer. A poll sends two, which stay below the limit of REST calls.
const ISSUER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct ChatgptLoginResponse {
    pub provider_id: String,
    pub user_code: String,
    pub verification_url: String,
    pub interval_seconds: u64,
    #[schema(example = "2026-04-09T12:00:00Z")]
    pub expires_at: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, ToSchema)]
pub struct StartLoginRequest {
    pub label: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct LoginPollResponse {
    pub status: String,
}

#[utoipa::path(
    post,
    path = "/system/assistant/providers/chatgpt/login",
    tag = "system/assistant",
    summary = "Start ChatGPT device login",
    description = r#"Starts a ChatGPT device login and registers the provider in a pending state.

**Authentication**: unrestricted realm bearer token of this realm; a path-restricted token is
refused. The provider is registered for the calling user alone.

**Behavior**
- The node asks the ChatGPT issuer for a device code and returns the user code together with the
  URL to enter it at; the browser step happens outside Aruna.
- The provider record is created right away with status `pending`, the fixed model set this node
  knows and `gpt-5.6-sol` as its default model.
- The device code and its identifier are encrypted with the provider and never reach the response.
- The login is completed by polling
  `POST /system/assistant/providers/{id}/login/poll`; nothing here waits for the user.
- `label` falls back to `ChatGPT` when it is omitted or blank.

**Limits**
- The login window is the one the issuer dictates, 15 minutes when it names none.
- `interval_seconds` is the shortest polling interval the issuer accepts, 5 when it names none."#,
    request_body(
        content = StartLoginRequest,
        description = "Optional provider label",
        example = json!({"label": "ChatGPT"})
    ),
    responses(
        (status = 201, description = "Login started; the pending provider exists from here on", body = ChatgptLoginResponse,
            example = json!({
                "provider_id": "01JCNCTR0123456789ABCDEFGH",
                "user_code": "ABCD-EFGH",
                "verification_url": "https://auth.openai.com/codex/device",
                "interval_seconds": 5,
                "expires_at": "2026-04-09T12:15:00Z"
            })),
        (status = 403, description = "The token belongs to another realm or carries path restrictions", body = ErrorResponse),
        (status = 404, description = "Assistant proxy disabled", body = ErrorResponse),
        (status = 502, description = "The ChatGPT issuer was unreachable or refused the device login", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn start_login(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    body: Option<Json<StartLoginRequest>>,
) -> ServerResult<(StatusCode, Json<ChatgptLoginResponse>)> {
    ensure_enabled(&state)?;
    let label = body
        .and_then(|Json(request)| request.label)
        .map(|label| label.trim().to_string())
        .filter(|label| !label.is_empty())
        .unwrap_or_else(|| "ChatGPT".to_string());
    let response = state
        .assistant_client()
        .ok_or_else(|| {
            ServerError::InternalError("assistant client unavailable".to_string().into())
        })?
        .post(format!(
            "{}/api/accounts/deviceauth/usercode",
            state.chatgpt_issuer()
        ))
        .json(&DeviceCodeRequest {
            client_id: CODEX_CLIENT_ID,
        })
        .timeout(ISSUER_TIMEOUT)
        .send()
        .await
        .map_err(|_| ServerError::BadGatewayReason("ChatGPT login unavailable".to_string()))?;
    if !response.status().is_success() {
        return Err(ServerError::BadGatewayReason(
            "ChatGPT device login failed".to_string(),
        ));
    }
    let device: DeviceCodeResponse = response.json().await.map_err(|_| {
        ServerError::BadGatewayReason("ChatGPT device response is invalid".to_string())
    })?;
    let now = unix_timestamp_secs();
    let expires_at = now.saturating_add(device.expires_in.max(1));
    let interval = device.interval.max(1);
    let provider_id = Ulid::generate().to_string();
    let base_url = validate_base_url(&state, state.chatgpt_base_url())?;
    let provider = AssistantProvider {
        provider_id: provider_id.clone(),
        user_id: auth.user_id,
        kind: AssistantProviderKind::Chatgpt,
        label,
        base_url,
        headers: EncryptedS3Secret::empty(),
        secret: EncryptedS3Secret::empty(),
        models: static_models().into_iter().map(|model| model.id).collect(),
        default_model: Some("gpt-5.6-sol".to_string()),
        created_at: now,
        status: AssistantProviderStatus::PendingLogin,
        token_obtained_at: None,
        login_expires_at: Some(expires_at),
        login_interval_seconds: Some(interval),
    };
    let secret = AssistantProviderSecret {
        device_auth_id: Some(Secret::new(device.device_auth_id)),
        user_code: Some(Secret::new(device.user_code.clone())),
        ..AssistantProviderSecret::empty()
    };
    drive(
        CreateProviderOperation::new(
            provider,
            secret,
            AssistantHeaders(BTreeMap::new()),
            state.credential_encryption_key().clone(),
        ),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok((
        StatusCode::CREATED,
        Json(ChatgptLoginResponse {
            provider_id,
            user_code: device.user_code,
            verification_url: format!("{}/codex/device", state.chatgpt_issuer()),
            interval_seconds: interval,
            expires_at: crate::routes::access::sessions::unix_rfc3339(expires_at),
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/system/assistant/providers/{id}/login/poll",
    tag = "system/assistant",
    summary = "Poll ChatGPT device login",
    description = r#"Reports how far a ChatGPT device login has come, and completes it once it has.

**Authentication**: unrestricted realm bearer token of this realm; a path-restricted token is
refused. Providers are self-scoped, so a caller reaches only their own.

**Behavior**
- `status` is `pending` while the user has not confirmed the code, `ready` once the tokens are
  encrypted into the provider, `denied` when the user declined, and `expired` after the window closed.
- On the first `ready` the tokens and the account id are encrypted, the device code is dropped and the
  provider becomes usable; a provider that is already ready answers without asking the issuer.
- Each call performs at most one upstream poll and never retries on its own: the caller polls until
  it sees a terminal status.

**Limits**
- Poll no faster than the `interval_seconds` the login route returned."#,
    params(("id" = String, Path, description = "Provider id, as a 26-character ULID")),
    responses(
        (status = 200, description = "How far the login has come", body = LoginPollResponse,
            example = json!({"status": "pending"})),
        (status = 403, description = "The token belongs to another realm or carries path restrictions", body = ErrorResponse),
        (status = 404, description = "No such ChatGPT provider for this user, or the assistant proxy is disabled", body = ErrorResponse),
        (status = 409, description = "Provider changed concurrently", body = ErrorResponse),
        (status = 502, description = "The ChatGPT issuer was unreachable or answered unusably", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn poll_login(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(provider_id): Path<String>,
) -> ServerResult<(StatusCode, Json<LoginPollResponse>)> {
    ensure_enabled(&state)?;
    let mut provider = load_provider(&state, auth.user_id, provider_id).await?;
    let expected = provider.clone();
    if provider.kind != AssistantProviderKind::Chatgpt {
        return Err(ServerError::NotFound);
    }
    if provider.status == AssistantProviderStatus::Ready {
        return Ok((
            StatusCode::OK,
            Json(LoginPollResponse {
                status: "ready".to_string(),
            }),
        ));
    }
    let now = unix_timestamp_secs();
    if provider
        .login_expires_at
        .is_some_and(|expiry| expiry <= now)
    {
        return Ok((
            StatusCode::OK,
            Json(LoginPollResponse {
                status: "expired".to_string(),
            }),
        ));
    }
    let mut secret = provider
        .open_secret(state.credential_encryption_key())
        .map_err(|_| {
            ServerError::InternalError("provider secret unavailable".to_string().into())
        })?;
    let device_auth_id = secret.device_auth_id.as_ref().ok_or_else(|| {
        ServerError::InternalError("ChatGPT pending login is incomplete".to_string().into())
    })?;
    let user_code = secret.user_code.as_ref().ok_or_else(|| {
        ServerError::InternalError("ChatGPT pending login is incomplete".to_string().into())
    })?;
    let response = state
        .assistant_client()
        .ok_or_else(|| {
            ServerError::InternalError("assistant client unavailable".to_string().into())
        })?
        .post(format!(
            "{}/api/accounts/deviceauth/token",
            state.chatgpt_issuer()
        ))
        .json(&DevicePollRequest {
            device_auth_id: device_auth_id.expose(),
            user_code: user_code.expose(),
        })
        .timeout(ISSUER_TIMEOUT)
        .send()
        .await
        .map_err(|_| ServerError::BadGatewayReason("ChatGPT login unavailable".to_string()))?;
    if matches!(
        response.status(),
        StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ) {
        return Ok((
            StatusCode::OK,
            Json(LoginPollResponse {
                status: "pending".to_string(),
            }),
        ));
    }
    if response.status() == StatusCode::BAD_REQUEST {
        let value = response
            .json::<serde_json::Value>()
            .await
            .unwrap_or_default();
        let error = value.get("error").and_then(|value| value.as_str());
        let status = match error {
            Some("access_denied" | "authorization_declined") => "denied",
            Some("expired_token") => "expired",
            Some("authorization_pending" | "slow_down") => "pending",
            _ => {
                return Err(ServerError::BadGatewayReason(
                    "ChatGPT login poll failed".to_string(),
                ));
            }
        };
        return Ok((
            StatusCode::OK,
            Json(LoginPollResponse {
                status: status.to_string(),
            }),
        ));
    }
    if !response.status().is_success() {
        return Err(ServerError::BadGatewayReason(
            "ChatGPT login poll failed".to_string(),
        ));
    }
    let success = response.json::<DevicePollSuccess>().await.map_err(|_| {
        ServerError::BadGatewayReason("ChatGPT login response is invalid".to_string())
    })?;
    let tokens = exchange_tokens(&state, success).await?;
    let account_id = extract_account_id(&tokens.id_token).ok_or_else(|| {
        ServerError::BadGatewayReason("ChatGPT account claim is missing".to_string())
    })?;
    secret.access_token = Some(Secret::new(tokens.access_token));
    secret.refresh_token = Some(Secret::new(tokens.refresh_token));
    secret.account_id = Some(Secret::new(account_id));
    secret.device_auth_id = None;
    secret.user_code = None;
    provider.status = AssistantProviderStatus::Ready;
    provider.token_obtained_at = Some(now);
    provider.login_expires_at = None;
    provider.login_interval_seconds = None;
    provider
        .encrypt_secret(
            state.credential_encryption_key(),
            &secret,
            rand::random::<[u8; 24]>(),
        )
        .map_err(|_| ServerError::InternalError("provider encryption failed".to_string().into()))?;
    save_provider(&state, auth.user_id, expected, provider).await?;
    Ok((
        StatusCode::OK,
        Json(LoginPollResponse {
            status: "ready".to_string(),
        }),
    ))
}

#[derive(Debug, Serialize)]
struct DeviceCodeRequest<'a> {
    client_id: &'a str,
}

#[derive(Deserialize)]
struct DeviceCodeResponse {
    device_auth_id: String,
    #[serde(alias = "user_code", alias = "usercode")]
    user_code: String,
    #[serde(
        default = "default_interval",
        deserialize_with = "deserialize_interval"
    )]
    interval: u64,
    #[serde(default = "default_login_ttl")]
    expires_in: u64,
}

#[derive(Serialize)]
struct DevicePollRequest<'a> {
    device_auth_id: &'a str,
    user_code: &'a str,
}

#[derive(Deserialize)]
struct DevicePollSuccess {
    authorization_code: String,
    code_verifier: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
    access_token: String,
    refresh_token: String,
}

#[derive(Serialize)]
struct RefreshRequest<'a> {
    client_id: &'a str,
    grant_type: &'a str,
    refresh_token: &'a str,
}

#[derive(Deserialize)]
struct RefreshResponse {
    id_token: Option<String>,
    access_token: Option<String>,
    refresh_token: Option<String>,
}

fn default_login_ttl() -> u64 {
    LOGIN_TTL_SECONDS
}

fn default_interval() -> u64 {
    5
}

fn deserialize_interval<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::String(text) => text.parse().map_err(serde::de::Error::custom),
        serde_json::Value::Number(number) => number
            .as_u64()
            .ok_or_else(|| serde::de::Error::custom("invalid interval")),
        _ => Ok(default_interval()),
    }
}

pub(super) fn static_models() -> Vec<ProviderModel> {
    [
        "gpt-5.6-sol",
        "gpt-5.6-luna",
        "gpt-5.6-terra",
        "gpt-5.5",
        "gpt-5.4",
        "gpt-5.3-codex",
        "gpt-5",
    ]
    .into_iter()
    .map(|id| ProviderModel {
        reasoning_efforts: super::reasoning_efforts(AssistantProviderKind::Chatgpt, id),
        id: id.to_string(),
        display_name: None,
        static_model: true,
    })
    .collect()
}

async fn exchange_tokens(
    state: &ServerState,
    success: DevicePollSuccess,
) -> ServerResult<TokenResponse> {
    let redirect_uri = format!("{}/deviceauth/callback", state.chatgpt_issuer());
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "authorization_code")
        .append_pair("code", &success.authorization_code)
        .append_pair("redirect_uri", &redirect_uri)
        .append_pair("client_id", CODEX_CLIENT_ID)
        .append_pair("code_verifier", &success.code_verifier)
        .finish();
    let response = state
        .assistant_client()
        .ok_or_else(|| {
            ServerError::InternalError("assistant client unavailable".to_string().into())
        })?
        .post(format!("{}/oauth/token", state.chatgpt_issuer()))
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .timeout(ISSUER_TIMEOUT)
        .send()
        .await
        .map_err(|_| ServerError::BadGatewayReason("ChatGPT login unavailable".to_string()))?;
    if !response.status().is_success() {
        return Err(ServerError::BadGatewayReason(
            "ChatGPT token exchange failed".to_string(),
        ));
    }
    response
        .json()
        .await
        .map_err(|_| ServerError::BadGatewayReason("ChatGPT token response is invalid".to_string()))
}

pub(super) async fn fresh_provider(
    state: &ServerState,
    provider: AssistantProvider,
) -> ServerResult<AssistantProvider> {
    if provider.status != AssistantProviderStatus::Ready {
        return Err(ServerError::BadRequestReason(
            "ChatGPT login is not ready".to_string(),
        ));
    }
    let now = unix_timestamp_secs();
    if provider
        .token_obtained_at
        .is_none_or(|obtained| now.saturating_sub(obtained) >= REFRESH_AGE_SECONDS)
    {
        refresh_provider(state, provider).await
    } else {
        Ok(provider)
    }
}

pub(super) async fn refresh_provider(
    state: &ServerState,
    provider: AssistantProvider,
) -> ServerResult<AssistantProvider> {
    let prior_obtained = provider.token_obtained_at;
    let prior_secret = provider
        .open_secret(state.credential_encryption_key())
        .map_err(|_| {
            ServerError::InternalError("provider secret unavailable".to_string().into())
        })?;
    let refresh_lock = state.chatgpt_lock(&provider.provider_id).await;
    let _guard = refresh_lock.lock().await;
    let mut provider = load_provider(state, provider.user_id, provider.provider_id).await?;
    let mut secret = provider
        .open_secret(state.credential_encryption_key())
        .map_err(|_| {
            ServerError::InternalError("provider secret unavailable".to_string().into())
        })?;
    if provider.token_obtained_at != prior_obtained
        || secret.access_token != prior_secret.access_token
        || secret.refresh_token != prior_secret.refresh_token
        || secret.account_id != prior_secret.account_id
    {
        return Ok(provider);
    }
    let expected = provider.clone();
    let refresh_token = secret.refresh_token.as_ref().ok_or_else(|| {
        ServerError::BadRequestReason("ChatGPT refresh token is unavailable".to_string())
    })?;
    let response = state
        .assistant_client()
        .ok_or_else(|| {
            ServerError::InternalError("assistant client unavailable".to_string().into())
        })?
        .post(format!("{}/oauth/token", state.chatgpt_issuer()))
        .json(&RefreshRequest {
            client_id: CODEX_CLIENT_ID,
            grant_type: "refresh_token",
            refresh_token: refresh_token.expose(),
        })
        .timeout(ISSUER_TIMEOUT)
        .send()
        .await
        .map_err(|_| ServerError::BadGatewayReason("ChatGPT refresh unavailable".to_string()))?;
    if !response.status().is_success() {
        return Err(ServerError::BadGatewayReason(
            "ChatGPT refresh failed".to_string(),
        ));
    }
    let refresh: RefreshResponse = response.json().await.map_err(|_| {
        ServerError::BadGatewayReason("ChatGPT refresh response is invalid".to_string())
    })?;
    if let Some(id_token) = refresh.id_token
        && let Some(account_id) = extract_account_id(&id_token)
    {
        secret.account_id = Some(Secret::new(account_id));
    }
    if let Some(access_token) = refresh.access_token {
        secret.access_token = Some(Secret::new(access_token));
    }
    if let Some(refresh_token) = refresh.refresh_token {
        secret.refresh_token = Some(Secret::new(refresh_token));
    }
    provider.token_obtained_at = Some(unix_timestamp_secs());
    provider
        .encrypt_secret(
            state.credential_encryption_key(),
            &secret,
            rand::random::<[u8; 24]>(),
        )
        .map_err(|_| ServerError::InternalError("provider encryption failed".to_string().into()))?;
    save_provider(state, provider.user_id, expected, provider).await
}

fn extract_account_id(id_token: &str) -> Option<String> {
    let payload = id_token.split('.').nth(1)?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    value
        .get("https://api.openai.com/auth")?
        .get("chatgpt_account_id")?
        .as_str()
        .map(ToOwned::to_owned)
}

#[cfg(test)]
#[path = "chatgpt_tests.rs"]
mod tests;
