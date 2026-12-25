//! Serves the realm federation settings and the signed realm descriptor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod export;
pub mod import;
pub mod link;
pub mod login;

pub use crate::auth::AcceptedRealmsSetting;
use crate::auth::RealmAuth;
use crate::auth::ensure_permission;
use crate::error::{JsonBody, ServerError, ServerResult};
use crate::lookup::actor;
use crate::metadata_errors::config_missing;
use crate::routes::git::versions::expected;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_secs;
use aruna_core::federation::{AcceptedRealms, FederationSettings, RegistrationMode};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::identity::realm::{OidcProviderConfig, RealmConfigDocument, RealmId};
use aruna_core::structs::placement::policy::document::policy_admin_path;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::set_federation::{SetFederationConfig, SetFederationOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::sync::Arc;
use url::Url;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(get_realm_federation, set_realm_federation))
        .routes(routes!(get_realm_descriptor))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RegistrationSetting {
    #[default]
    Enabled,
    Disabled,
}

/// Realm federation settings. The request replaces the stored settings; the
/// response adds the descriptor signed from them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RealmFederation {
    pub name: String,
    /// Public realm description; a request without it keeps the stored one.
    #[serde(default)]
    pub description: Option<String>,
    /// Public contact email address; `null` clears it, a request without it keeps the stored one.
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = Option<String>)]
    pub contact: Option<Option<String>>,
    /// Ids of configured OIDC providers shown to other realms, in order; a request without them
    /// keeps the stored ones.
    #[serde(default)]
    #[schema(value_type = Vec<String>, required = false)]
    pub login_providers: Option<Vec<String>>,
    pub api_url: String,
    pub portal_url: String,
    /// No URL means no registry traffic.
    #[serde(default)]
    pub registry_url: Option<String>,
    /// Acts only when a registry URL is set.
    #[serde(default)]
    pub registration: RegistrationSetting,
    #[serde(default)]
    pub accepted_realms: AcceptedRealmsSetting,
    #[serde(default, skip_deserializing, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object, read_only)]
    pub descriptor: Option<Value>,
}

/// A field present in the body, `null` included, as `Some`; an omitted one stays `None`.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(deserializer).map(Some)
}

impl RealmFederation {
    fn from_settings(settings: &FederationSettings) -> ServerResult<Self> {
        Ok(Self {
            name: settings.name.clone(),
            description: Some(settings.description.clone()),
            contact: Some(settings.contact.clone()),
            login_providers: Some(settings.login_providers.clone()),
            api_url: settings.api_url.to_string(),
            portal_url: settings.portal_url.to_string(),
            registry_url: settings.registry_url.as_ref().map(Url::to_string),
            registration: match settings.registration {
                RegistrationMode::Enabled => RegistrationSetting::Enabled,
                RegistrationMode::Disabled => RegistrationSetting::Disabled,
            },
            accepted_realms: AcceptedRealmsSetting::from(&settings.accepted_realms),
            descriptor: Some(
                serde_json::to_value(&settings.descriptor)
                    .map_err(|error| ServerError::InternalError(error.into()))?,
            ),
        })
    }
}

#[utoipa::path(
    get,
    path = "/system/realm/federation",
    tag = "system/realm",
    summary = "Get the realm federation settings",
    description = r#"Returns the stored realm-wide federation settings with the descriptor signed from them.

**Authentication**: realm bearer token with WRITE on the realm configuration admin path.

**Behavior**
- The body has the form the PUT route takes and returns. Load it before a change, so a save
  keeps the settings the change does not touch.
- The `ETag` header holds the quoted digest of the stored settings. A change sends it back as
  `If-Match`.
- A realm without federation settings answers 404 with code `federation_unset`; the first setup
  then sends `If-None-Match: *`."#,
    responses(
        (status = 200, description = "The stored settings with the signed descriptor", body = RealmFederation,
            headers(("ETag" = String, description = "Quoted digest of the stored settings")),
            example = json!({
                "name": "Example realm",
                "description": "",
                "contact": null,
                "login_providers": [],
                "api_url": "https://api.example.org/api/v1",
                "portal_url": "https://portal.example.org/",
                "registry_url": "https://registry.example.org/",
                "registration": "enabled",
                "accepted_realms": {"mode": "none"},
                "descriptor": {
                    "payload": {
                        "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31],
                        "name": "Example realm",
                        "description": "",
                        "api_url": "https://api.example.org/api/v1",
                        "portal_url": "https://portal.example.org/",
                        "contact": null,
                        "login_providers": [],
                        "issued_at": 1791000000
                    },
                    "signer": "Realm",
                    "signature": "<hex ed25519 signature>"
                }
            })),
        (status = 403, description = "Caller is not a realm config admin", body = crate::error::ErrorResponse),
        (status = 404, description = "The realm has no federation settings; code `federation_unset`", body = crate::error::ErrorResponse),
        (status = 503, description = "This node holds no configuration document for its realm; code `realm_config_missing`", body = crate::error::ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_realm_federation(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
) -> ServerResult<(HeaderMap, Json<RealmFederation>)> {
    let config = read_config(&state).await?;
    ensure_permission(
        &state,
        &auth,
        policy_admin_path(state.get_realm_id()),
        Permission::WRITE,
    )
    .await?;
    let settings = config.federation.as_ref().ok_or_else(|| {
        ServerError::Refused(
            StatusCode::NOT_FOUND,
            "federation_unset",
            "the realm has no federation settings".to_string(),
        )
    })?;
    settings_response(settings, &config.oidc_providers)
}

#[utoipa::path(
    put,
    path = "/system/realm/federation",
    tag = "system/realm",
    summary = "Replace the realm federation settings",
    description = r#"Replaces the realm-wide federation settings and signs a new realm descriptor from them.

**Authentication**: realm bearer token with WRITE on the realm configuration admin path. A
management node serves the call and signs the descriptor; every other node relays it to one.

**Behavior**
- `name`, `description`, `contact`, `login_providers`, `api_url` and `portal_url` form the signed
  descriptor. Each change issues a newer descriptor, and the reporting management node sends it
  to the registry within seconds. The realm id never changes.
- `description` is optional; a request without it keeps the stored description (at first setup,
  the realm description). A given description also replaces the realm description in
  `GET /system/realm`. `contact` is an optional email address; an empty value or `null` clears
  it, a request without it keeps the stored one.
- `login_providers` names configured OIDC provider ids; the descriptor carries each with its
  issuer. An unknown id answers 400. A request without the field keeps the stored ones.
- `registry_url` is optional; without it the realm sends nothing to a registry.
- `registration` acts only when a registry URL is set.
- `accepted_realms` defaults to `none`. `any` must be chosen explicitly.
- The call needs one precondition. `If-Match` names the `ETag` of the settings the change is
  based on. `If-None-Match: *` is for the first setup, when the realm has no settings yet.
- The precondition is checked in the same transaction as the write. Settings changed since they
  were read, or already set up, answer 412 with code `settings_changed`; reload and apply the
  change again. A call without a precondition answers 428.
- The response carries the `ETag` of the new settings.

**Limits**
- URLs must use HTTPS; plain HTTP is accepted only for loopback hosts.
- `name` must not be empty and holds at most 128 characters; `description` holds at most 4096
  and `contact` at most 254; `only` lists at most 1024 realms."#,
    request_body(
        content = RealmFederation,
        description = "The complete federation settings to store",
        example = json!({
            "name": "Example realm",
            "description": "Research data of the example institute",
            "contact": "data@example.org",
            "login_providers": ["default"],
            "api_url": "https://api.example.org/api/v1",
            "portal_url": "https://portal.example.org/",
            "registry_url": "https://registry.example.org/",
            "registration": "enabled",
            "accepted_realms": {"mode": "only", "realms": ["AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"]}
        })
    ),
    params(
        ("If-Match" = Option<String>, Header, description = "Quoted `ETag` of the settings the change is based on"),
        ("If-None-Match" = Option<String>, Header, description = "`*` for the first setup, when the realm has no settings yet")
    ),
    responses(
        (status = 200, description = "The stored settings with the signed descriptor", body = RealmFederation,
            headers(("ETag" = String, description = "Quoted digest of the new settings")),
            example = json!({
                "name": "Example realm",
                "description": "",
                "contact": null,
                "login_providers": [],
                "api_url": "https://api.example.org/api/v1",
                "portal_url": "https://portal.example.org/",
                "registry_url": "https://registry.example.org/",
                "registration": "enabled",
                "accepted_realms": {"mode": "any"},
                "descriptor": {
                    "payload": {
                        "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31],
                        "name": "Example realm",
                        "description": "",
                        "api_url": "https://api.example.org/api/v1",
                        "portal_url": "https://portal.example.org/",
                        "contact": null,
                        "login_providers": [],
                        "issued_at": 1791000000
                    },
                    "signer": "Realm",
                    "signature": "<hex ed25519 signature>"
                }
            })),
        (status = 400, description = "Malformed body, a malformed or non-HTTPS URL, an empty or too long name, a too long description, a malformed contact, an unknown or repeated login provider, a malformed realm id or too many accepted realms", body = crate::error::ErrorResponse),
        (status = 403, description = "Caller is not a realm config admin", body = crate::error::ErrorResponse),
        (status = 409, description = "Another update of the realm configuration won the race; retry", body = crate::error::ErrorResponse),
        (status = 412, description = "The settings changed since they were read, or are already set up; code `settings_changed`", body = crate::error::ErrorResponse),
        (status = 428, description = "Neither `If-Match` nor `If-None-Match: *` was sent", body = crate::error::ErrorResponse),
        (status = 502, description = "A relayed call failed after the management node may already have applied it; code `relay_failed`", body = crate::error::ErrorResponse),
        (status = 503, description = "This node holds no configuration document for its realm (code `realm_config_missing`), storage cleanup capacity is exhausted, or no management node was reachable (code `no_management_node`)", body = crate::error::ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn set_realm_federation(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    headers: HeaderMap,
    JsonBody(request): JsonBody<RealmFederation>,
) -> ServerResult<(HeaderMap, Json<RealmFederation>)> {
    read_config(&state).await?;
    ensure_permission(
        &state,
        &auth,
        policy_admin_path(state.get_realm_id()),
        Permission::WRITE,
    )
    .await?;
    let expected = expected_settings(&headers)?;
    let accepted_realms = match request.accepted_realms {
        AcceptedRealmsSetting::None => AcceptedRealms::None,
        AcceptedRealmsSetting::Any => AcceptedRealms::Any,
        AcceptedRealmsSetting::Only { realms } => AcceptedRealms::Only(
            realms
                .iter()
                .map(|realm| {
                    RealmId::from_base64(realm)
                        .map_err(|_| ServerError::BadRequestReason(format!("{realm}: realm id")))
                })
                .collect::<ServerResult<_>>()?,
        ),
    };
    let config = SetFederationConfig {
        actor: actor(&state, &auth),
        auth_context: Some(auth),
        node_capabilities: state.node_capabilities().clone(),
        name: request.name,
        description: request.description,
        contact: (request.contact).map(|given| given.filter(|contact| !contact.trim().is_empty())),
        login_providers: request.login_providers,
        api_url: parse_url(&request.api_url)?,
        portal_url: parse_url(&request.portal_url)?,
        registry_url: request.registry_url.as_deref().map(parse_url).transpose()?,
        registration: match request.registration {
            RegistrationSetting::Enabled => RegistrationMode::Enabled,
            RegistrationSetting::Disabled => RegistrationMode::Disabled,
        },
        accepted_realms,
        expected,
        now: unix_timestamp_secs(),
    };
    let stored = drive(SetFederationOperation::new(config), &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    let settings = stored.federation.as_ref().ok_or_else(|| {
        ServerError::InternalError("federation settings missing".to_string().into())
    })?;
    settings_response(settings, &stored.oidc_providers)
}

#[utoipa::path(
    get,
    path = "/system/realm/descriptor",
    tag = "system/realm",
    summary = "Get the signed realm descriptor",
    description = r#"Returns the realm descriptor signed by the realm key or a delegated issuer key.

**Authentication**: none. Any origin may read it (`Access-Control-Allow-Origin: *`).

**Behavior**
- The same descriptor is served by the portal at `/.well-known/aruna-realm`.
- The signature covers the domain-tagged postcard encoding of `payload` and verifies against
  the realm id, which is the realm's ed25519 public key.
- A newer `issued_at` supersedes older descriptors."#,
    responses(
        (status = 200, description = "The signed realm descriptor", body = Value,
            example = json!({
                "payload": {
                    "realm_id": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31],
                    "name": "Example realm",
                    "description": "",
                    "api_url": "https://api.example.org/api/v1",
                    "portal_url": "https://portal.example.org/",
                    "contact": null,
                    "login_providers": [],
                    "issued_at": 1791000000
                },
                "signer": "Realm",
                "signature": "<hex ed25519 signature>"
            })),
        (status = 404, description = "The realm has no federation settings")
    )
)]
pub async fn get_realm_descriptor(State(state): State<Arc<ServerState>>) -> Response {
    descriptor_response(&state).await
}

/// The stored signed descriptor, readable from any origin.
pub async fn descriptor_response(state: &ServerState) -> Response {
    let config = match drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(config) => config,
        Err(GetConfigError::DocumentNotFound) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return ServerError::InternalError(error.into()).into_response(),
    };
    let Some(settings) = config.federation else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = Json(settings.descriptor).into_response();
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}

/// Policy checks need the realm config, so its absence is read before they can turn it into 403.
async fn read_config(state: &ServerState) -> ServerResult<RealmConfigDocument> {
    drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        GetConfigError::DocumentNotFound => config_missing(),
        error => ServerError::InternalError(error.into()),
    })
}

/// The settings with their digest as a quoted `ETag`, the version a later change names. A login
/// provider the realm no longer has is left out, so the body can be saved again.
fn settings_response(
    settings: &FederationSettings,
    providers: &[OidcProviderConfig],
) -> ServerResult<(HeaderMap, Json<RealmFederation>)> {
    let digest = settings
        .digest()
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let etag = HeaderValue::from_str(&format!("\"{digest}\""))
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let mut body = RealmFederation::from_settings(settings)?;
    if let Some(listed) = body.login_providers.as_mut() {
        listed.retain(|id| providers.iter().any(|provider| provider.id == *id));
    }
    Ok((HeaderMap::from_iter([(header::ETAG, etag)]), Json(body)))
}

/// The settings digest a change expects: `If-Match` names one, `If-None-Match: *` none.
fn expected_settings(headers: &HeaderMap) -> ServerResult<Option<String>> {
    if let Some(digest) = expected(headers) {
        return Ok(Some(digest));
    }
    match headers.get(header::IF_NONE_MATCH) {
        Some(value) if value.as_bytes().trim_ascii() == b"*" => Ok(None),
        _ => Err(ServerError::Refused(
            StatusCode::PRECONDITION_REQUIRED,
            "precondition_required",
            "send If-Match with the settings ETag, or If-None-Match: * for a first setup"
                .to_string(),
        )),
    }
}

fn parse_url(value: &str) -> ServerResult<Url> {
    Url::parse(value).map_err(|error| ServerError::BadRequestReason(format!("{value}: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::federation::{RealmDescriptor, Signed};
    use aruna_core::structs::identity::auth::NodeCapabilities;

    // A login provider the realm no longer has is not answered, since a save would refuse it.
    #[test]
    fn gone_provider_hidden() {
        let key = ed25519_dalek::SigningKey::from_bytes(&[9; 32]);
        let provider = |id: &str| OidcProviderConfig {
            id: id.to_string(),
            issuer: format!("https://{id}.example.org"),
            audience: "aruna".to_string(),
            discovery_url: format!("https://{id}.example.org/.well-known/openid-configuration"),
        };
        let descriptor = RealmDescriptor {
            realm_id: RealmId::from_bytes(key.verifying_key().to_bytes()),
            name: "Realm".to_string(),
            description: String::new(),
            api_url: Url::parse("https://api.example.org/").unwrap(),
            portal_url: Url::parse("https://portal.example.org/").unwrap(),
            contact: None,
            login_providers: Vec::new(),
            issued_at: 1,
        };
        let capabilities = NodeCapabilities::management_node(key).unwrap();
        let settings = FederationSettings {
            name: "Realm".to_string(),
            description: String::new(),
            contact: None,
            login_providers: vec!["main".to_string(), "gone".to_string()],
            api_url: descriptor.api_url.clone(),
            portal_url: descriptor.portal_url.clone(),
            registry_url: None,
            registration: RegistrationMode::Disabled,
            accepted_realms: AcceptedRealms::None,
            descriptor: Signed::sign(descriptor, &capabilities).unwrap(),
        };
        let (_, Json(body)) = settings_response(&settings, &[provider("main")]).unwrap();
        assert_eq!(body.login_providers, Some(vec!["main".to_string()]));
    }
}
