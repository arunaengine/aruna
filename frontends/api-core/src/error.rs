//! Defines the server error types and how they turn into HTTP status codes and bodies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::array::TryFromSliceError;

use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::metadata::{MetadataValidationViolation, ProfileValidationFinding};
use aruna_core::structs::identity::features::{Feature, Resolved, Scope};
use aruna_ops_identity::auth::error::ArunaBearerError;
use axum::Json;
use axum::body::{HttpBody, to_bytes};
use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRequest, Request};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

#[derive(Debug, Error)]
pub enum S3ServerError {
    #[error(transparent)]
    DomainError(#[from] s3s::host::DomainError),
    #[error(transparent)]
    IoError(#[from] std::io::Error),
}

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("Unimplemented")]
    Unimplemented,
    #[error("Not found")]
    NotFound,
    #[error("Feature disabled")]
    FeatureDisabled(&'static str),
    #[error("Unauthorized")]
    Unauthorized,
    #[error("Forbidden")]
    Forbidden,
    /// The cause is logged when the response is built; the body never shows it.
    #[error("{0}")]
    InternalError(Box<dyn std::error::Error + Send + Sync>),
    #[error("{0}")]
    Conflict(String),
    /// The bytes a caller acted on are no longer the bytes on disk. The local
    /// data is preserved and the attempt is refused, never applied blindly.
    #[error("{0}")]
    PreconditionFailed(String),
    #[error("{0}")]
    JobPlanConflict(String),
    /// Standing compute quota refused a new admission; the typed reason is
    /// carried in the body so a client can act on the exact dimension.
    #[error("{0}")]
    ComputeQuotaDenied(aruna_core::compute::quota::QuotaDenied),
    #[error("{0}")]
    PayloadTooLarge(String),
    /// The caller used up today's central assistant calls; retry after the next UTC midnight.
    #[error("daily assistant limit reached")]
    AssistantQuota {
        used: u32,
        limit: u32,
        retry_after: u64,
    },
    /// The record existed and was deleted; unlike a 404 it will not come back.
    #[error("{0}")]
    Gone(String),
    #[error("Bad request")]
    BadRequest,
    /// A write surface named a label the owning node derives for itself.
    #[error("label `{0}` is reserved and derived by the owning node")]
    ReservedLabel(String),
    #[error("{0}")]
    BadRequestReason(String),
    #[error("{0}")]
    BadRequestMessage(String),
    #[error("Metadata validation failed")]
    MetadataValidation(Vec<MetadataValidationViolation>),
    /// The dataset crate does not meet the repository's requirements; the body lists findings.
    /// The second value counts findings left out of the capped list.
    #[error("the dataset does not meet the repository's requirements")]
    RequirementsUnmet(Vec<ProfileValidationFinding>, usize),
    /// The connector's repository kind cannot do the requested action.
    #[error("{0}")]
    NotSupported(String),
    #[error("Metadata Profile validation failed")]
    MetadataProfileValidation(Vec<ProfileValidationFinding>),
    #[error("Bad gateway")]
    BadGateway,
    #[error("{0}")]
    BadGatewayReason(String),
    #[error("Service unavailable")]
    ServiceUnavailable,
    #[error("{0}")]
    ServiceUnavailableReason(String),
    /// A management-only route reached a node that is not one, and no management
    /// node answered the relay.
    #[error("No management node is reachable")]
    NoManagementNode,
    /// A relayed request failed after the management node could already have
    /// applied it, so it must not be re-sent to another node.
    #[error("Relaying to a management node failed")]
    RelayFailed,
    /// A refusal with its own status and machine-readable code, such as `bucket_locked`.
    #[error("{2}")]
    Refused(StatusCode, &'static str, String),
    /// A rate or concurrency limit refusal carrying a `Retry-After` interval in seconds.
    #[error("{message}")]
    Limited {
        code: &'static str,
        message: String,
        retry_after: u64,
    },
    /// The node cannot keep up with new documents; the create was not stored.
    #[error(
        "this node cannot keep up with new documents; nothing was stored, try again in 5 seconds"
    )]
    NodeBusy,
    /// A feature the node, realm or group has off refused a new start or write.
    #[error("{}", feature_message(.0, .1))]
    FeatureOff(Feature, Resolved),
}

/// The body of a `403` refusal by a feature that is off.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct FeatureRefusal {
    /// Always `feature_disabled`.
    pub error: String,
    /// The feature key, such as `shares`.
    pub feature: String,
    /// The layer that turned it off: `node`, `realm`, `group`, `default` or `dependency`.
    pub scope: String,
    pub message: String,
}

fn feature_message(feature: &Feature, resolved: &Resolved) -> String {
    let name = feature.name();
    match (resolved.scope, resolved.dependency) {
        (Scope::Node, _) => format!("The feature `{name}` is turned off on this node."),
        (Scope::Realm, _) => format!("The feature `{name}` is turned off in this realm."),
        (Scope::Group, _) => format!("The feature `{name}` is turned off for this group."),
        (Scope::Default, _) => {
            format!("The feature `{name}` is off until a realm admin turns it on.")
        }
        (Scope::Dependency, parent) => format!(
            "The feature `{name}` needs `{}`, which is turned off.",
            parent.map_or("another feature", Feature::name)
        ),
    }
}

#[derive(Debug, Error)]
pub enum TokenError {
    #[error("Realm is not trusted")]
    RealmNotTrusted,
    #[error("TokenBlacklisted")]
    TokenBlacklisted,
    #[error("Invalid issuer key")]
    InvalidIssuerKey,
    #[error(transparent)]
    PublicKeyError(#[from] ed25519_dalek::ed25519::Error),
    #[error("Token expired")]
    Expired,
    #[error("Token lifetime exceeds the revocable maximum")]
    LifetimeTooLong,
    #[error("Revocation state is unavailable")]
    RevocationUnavailable,
    #[error("Invalid server token")]
    InvalidServerToken,
    #[error("Error decoding AuthContext")]
    AuthContextConversion(#[from] ConversionError),
    #[error(transparent)]
    FromSliceError(#[from] TryFromSliceError),
    #[error(transparent)]
    PublicConversionError(#[from] ed25519_dalek::pkcs8::spki::Error),
    #[error(transparent)]
    PrivateConversionError(#[from] ed25519_dalek::pkcs8::Error),
    #[error(transparent)]
    JWTError(#[from] jsonwebtoken::errors::Error),
    #[error(transparent)]
    Base64Error(#[from] base64::DecodeError),
}

impl From<ArunaBearerError> for TokenError {
    fn from(error: ArunaBearerError) -> Self {
        match error {
            ArunaBearerError::RealmNotTrusted => Self::RealmNotTrusted,
            ArunaBearerError::TokenRevoked => Self::TokenBlacklisted,
            ArunaBearerError::InvalidIssuerKey => Self::InvalidIssuerKey,
            ArunaBearerError::Expired => Self::Expired,
            ArunaBearerError::LifetimeTooLong => Self::LifetimeTooLong,
            ArunaBearerError::RevocationUnavailable => Self::RevocationUnavailable,
            ArunaBearerError::InvalidServerToken => Self::InvalidServerToken,
            ArunaBearerError::AuthContextConversion(error) => Self::AuthContextConversion(error),
            ArunaBearerError::PublicKeyError(error) => Self::PublicKeyError(error),
            ArunaBearerError::FromSliceError(error) => Self::FromSliceError(error),
            ArunaBearerError::PublicConversionError(error) => Self::PublicConversionError(error),
            ArunaBearerError::JwtError(error) => Self::JWTError(error),
            ArunaBearerError::Base64Error(error) => Self::Base64Error(error),
        }
    }
}

#[derive(Debug, Error)]
pub enum OidcError {
    #[error("OIDC is not configured")]
    NotConfigured,
    #[error("OIDC provider not found")]
    ProviderNotFound,
    #[error("unsupported OIDC signing algorithm")]
    UnsupportedAlgorithm,
    #[error("OIDC key id is missing")]
    MissingKeyId,
    #[error("OIDC signing key not found")]
    SigningNotFound,
    #[error("OIDC provider unavailable")]
    ProviderUnavailable,
    #[error("OIDC token subject is missing")]
    MissingSubject,
    #[error("OIDC configuration error: {0}")]
    Internal(String),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    Jwt(#[from] jsonwebtoken::errors::Error),
    #[error(transparent)]
    Serde(#[from] serde_json::Error),
}

/// Standard error response for API endpoints.
///
/// All API endpoints return this structure for error responses.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(example = json!({"error": "Not found", "code": "Not found"}))]
pub struct ErrorResponse {
    /// Error message describing what went wrong.
    pub error: String,
    /// Optional error code for programmatic handling.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Optional additional details about the error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
    /// Structured metadata validation failures.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub violations: Option<Vec<ValidationViolationResponse>>,
    /// Structured Profile validation findings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub findings: Option<Vec<ProfileFindingResponse>>,
    /// How many further findings the capped findings list leaves out.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub omitted_findings: Option<usize>,
    /// The exact quota refusal behind a 409 or 429, when one caused it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota: Option<QuotaDeniedResponse>,
}

/// Why a standing compute quota refused a new admission, with the numbers the
/// decision used. Group totals are approximate across partitions.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct QuotaDeniedResponse {
    /// `job` for a per-job ceiling, `group` for the group's standing cap, `user` for a daily
    /// per-user count.
    pub scope: String,
    /// `jobs`, `cpu_cores`, `ram_bytes`, `disk_bytes`, `walltime_ms` or `assistant_requests`.
    pub dimension: String,
    pub observed: u64,
    pub requested: u64,
    pub limit: u64,
}

impl From<aruna_core::compute::quota::QuotaDenied> for QuotaDeniedResponse {
    fn from(denied: aruna_core::compute::quota::QuotaDenied) -> Self {
        use aruna_core::compute::quota::{QuotaDimension, QuotaScope};
        Self {
            scope: match denied.scope {
                QuotaScope::Job => "job",
                QuotaScope::Group => "group",
            }
            .to_string(),
            dimension: match denied.dimension {
                QuotaDimension::Jobs => "jobs",
                QuotaDimension::CpuCores => "cpu_cores",
                QuotaDimension::RamBytes => "ram_bytes",
                QuotaDimension::DiskBytes => "disk_bytes",
                QuotaDimension::WalltimeMs => "walltime_ms",
            }
            .to_string(),
            observed: denied.observed,
            requested: denied.requested,
            limit: denied.limit,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ValidationViolationResponse {
    pub code: String,
    pub message: String,
    pub pointer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = ProfileValidationFindingResponse)]
pub struct ProfileFindingResponse {
    pub code: String,
    pub severity: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub focus_node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub rule: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_revision: Option<String>,
    pub completeness: String,
}

impl From<ProfileValidationFinding> for ProfileFindingResponse {
    fn from(finding: ProfileValidationFinding) -> Self {
        Self {
            code: finding.code,
            severity: format!("{:?}", finding.severity).to_lowercase(),
            focus_node: finding.focus_node,
            path: finding.path,
            rule: finding.rule,
            message: finding.message,
            profile_revision: finding.profile_revision,
            completeness: format!("{:?}", finding.completeness).to_lowercase(),
        }
    }
}

impl From<MetadataValidationViolation> for ValidationViolationResponse {
    fn from(violation: MetadataValidationViolation) -> Self {
        Self {
            code: violation.code,
            message: violation.message,
            pointer: violation.pointer,
            entity_id: violation.entity_id,
        }
    }
}

impl ErrorResponse {
    /// Create a simple error response with just a message.
    #[inline]
    #[must_use]
    pub fn new(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            code: None,
            details: None,
            violations: None,
            findings: None,
            omitted_findings: None,
            quota: None,
        }
    }

    /// Create an error response with a code.
    #[inline]
    #[must_use]
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }

    /// Create an error response with details.
    #[inline]
    #[must_use]
    pub fn with_details(mut self, details: impl Into<String>) -> Self {
        self.details = Some(details.into());
        self
    }

    #[inline]
    #[must_use]
    pub fn with_violations(mut self, violations: Vec<ValidationViolationResponse>) -> Self {
        self.violations = Some(violations);
        self
    }

    #[inline]
    #[must_use]
    pub fn with_findings(mut self, findings: Vec<ProfileFindingResponse>) -> Self {
        self.findings = Some(findings);
        self
    }

    #[inline]
    #[must_use]
    pub fn with_quota(mut self, quota: QuotaDeniedResponse) -> Self {
        self.quota = Some(quota);
        self
    }
}

impl<E: std::fmt::Display> From<E> for ErrorResponse {
    fn from(e: E) -> Self {
        Self::new(e.to_string())
    }
}

/// Result type alias for handlers.
pub type ServerResult<T> = Result<T, ServerError>;

/// Exhausted cleanup capacity stays retryable; every other storage fault is internal.
/// A route that answers a transaction conflict with 409 matches it first, with its own text.
impl From<StorageError> for ServerError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::CleanupCapacity => Self::ServiceUnavailableReason(
                "storage cleanup capacity exhausted; retry".to_string(),
            ),
            other => Self::InternalError(other.into()),
        }
    }
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        self.log_internal();
        if let ServerError::FeatureOff(feature, resolved) = &self {
            let body = FeatureRefusal {
                error: "feature_disabled".to_string(),
                feature: feature.name().to_string(),
                scope: resolved.scope.name().to_string(),
                message: self.to_string(),
            };
            return (StatusCode::FORBIDDEN, Json(body)).into_response();
        }
        let status = self.status_code();
        let body = self.response_body();

        let mut response = (status, Json(body)).into_response();
        if matches!(
            &self,
            ServerError::ServiceUnavailable
                | ServerError::ServiceUnavailableReason(_)
                | ServerError::NoManagementNode
                | ServerError::Refused(StatusCode::TOO_MANY_REQUESTS, ..)
                | ServerError::Refused(_, "dataset_busy", _)
        ) || matches!(&self, ServerError::MetadataProfileValidation(findings) if profile_validation_unavailable(findings))
        {
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from_static("1"),
            );
        }
        if matches!(&self, ServerError::NodeBusy) {
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from_static("5"),
            );
        }
        if let ServerError::AssistantQuota { retry_after, .. }
        | ServerError::Limited { retry_after, .. } = &self
        {
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                (*retry_after).max(1).into(),
            );
        }
        response
    }
}

impl ServerError {
    /// A realm configuration write that lost to a concurrent one; the caller may retry.
    pub fn config_conflict() -> Self {
        Self::Conflict("concurrent realm configuration update conflict; retry".to_string())
    }

    /// Logs the cause of an internal error, which no answer shows.
    pub fn log_internal(&self) {
        if let ServerError::InternalError(source) = self {
            tracing::error!(error = %source, "internal server error");
        }
    }

    pub fn response_body(&self) -> ErrorResponse {
        let mut body = ErrorResponse::new(self.public_message()).with_code(self.error_code());
        if let ServerError::MetadataValidation(violations) = self {
            body = body.with_violations(violations.iter().cloned().map(Into::into).collect());
        }
        if let ServerError::MetadataProfileValidation(findings)
        | ServerError::RequirementsUnmet(findings, _) = self
        {
            body = body.with_findings(findings.iter().cloned().map(Into::into).collect());
        }
        if let ServerError::RequirementsUnmet(_, omitted) = self {
            body.omitted_findings = Some(*omitted).filter(|omitted| *omitted > 0);
        }
        if let ServerError::ComputeQuotaDenied(denied) = self {
            body = body.with_quota((*denied).into());
        }
        if let ServerError::AssistantQuota { used, limit, .. } = self {
            body = body.with_quota(QuotaDeniedResponse {
                scope: "user".to_string(),
                dimension: "assistant_requests".to_string(),
                observed: u64::from(*used),
                requested: 1,
                limit: u64::from(*limit),
            });
        }
        body
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            ServerError::Unimplemented => StatusCode::NOT_IMPLEMENTED,
            ServerError::NotFound | ServerError::FeatureDisabled(_) => StatusCode::NOT_FOUND,
            ServerError::Unauthorized => StatusCode::UNAUTHORIZED,
            ServerError::Forbidden => StatusCode::FORBIDDEN,
            ServerError::InternalError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            ServerError::Conflict(_)
            | ServerError::JobPlanConflict(_)
            | ServerError::ComputeQuotaDenied(_) => StatusCode::CONFLICT,
            ServerError::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            ServerError::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            ServerError::AssistantQuota { .. } => StatusCode::TOO_MANY_REQUESTS,
            ServerError::Gone(_) => StatusCode::GONE,
            ServerError::BadRequest
            | ServerError::ReservedLabel(_)
            | ServerError::BadRequestReason(_)
            | ServerError::BadRequestMessage(_)
            | ServerError::MetadataValidation(_)
            | ServerError::RequirementsUnmet(..)
            | ServerError::NotSupported(_) => StatusCode::BAD_REQUEST,
            ServerError::MetadataProfileValidation(findings) => {
                if profile_validation_unavailable(findings) {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::BAD_REQUEST
                }
            }
            ServerError::BadGateway
            | ServerError::BadGatewayReason(_)
            | ServerError::RelayFailed => StatusCode::BAD_GATEWAY,
            ServerError::ServiceUnavailable
            | ServerError::ServiceUnavailableReason(_)
            | ServerError::NodeBusy
            | ServerError::NoManagementNode => StatusCode::SERVICE_UNAVAILABLE,
            ServerError::Refused(status, ..) => *status,
            ServerError::Limited { .. } => StatusCode::TOO_MANY_REQUESTS,
            ServerError::FeatureOff(..) => StatusCode::FORBIDDEN,
        }
    }

    fn error_code(&self) -> String {
        match self {
            ServerError::Unimplemented => "Not implemented".to_string(),
            ServerError::NotFound => "Not found".to_string(),
            ServerError::FeatureDisabled(code) => (*code).to_string(),
            ServerError::Unauthorized => "Not authorized".to_string(),
            ServerError::Forbidden => "Forbidden".to_string(),
            ServerError::InternalError(_) => "Internal error".to_string(),
            ServerError::Conflict(_) => "Conflict".to_string(),
            ServerError::JobPlanConflict(_) => "JobPlanConflict".to_string(),
            ServerError::ComputeQuotaDenied(_) => "compute_quota_denied".to_string(),
            ServerError::PreconditionFailed(_) => "Precondition failed".to_string(),
            ServerError::PayloadTooLarge(_) => "Payload too large".to_string(),
            ServerError::AssistantQuota { .. } => "assistant_quota_exhausted".to_string(),
            ServerError::Gone(_) => "Gone".to_string(),
            ServerError::ReservedLabel(_) => "reserved_label".to_string(),
            ServerError::BadRequest
            | ServerError::BadRequestReason(_)
            | ServerError::BadRequestMessage(_) => "Bad request".to_string(),
            ServerError::MetadataValidation(_) => "Validation failed".to_string(),
            ServerError::RequirementsUnmet(..) => "requirements_unmet".to_string(),
            ServerError::NotSupported(_) => "not_supported".to_string(),
            ServerError::MetadataProfileValidation(findings) => findings.first().map_or_else(
                || "profile_validation_failed".to_string(),
                |finding| finding.code.clone(),
            ),
            ServerError::BadGateway | ServerError::BadGatewayReason(_) => "Bad gateway".to_string(),
            ServerError::ServiceUnavailable | ServerError::ServiceUnavailableReason(_) => {
                "Service unavailable".to_string()
            }
            ServerError::NoManagementNode => "no_management_node".to_string(),
            ServerError::NodeBusy => "node_busy".to_string(),
            ServerError::RelayFailed => "relay_failed".to_string(),
            ServerError::Refused(_, code, _) => (*code).to_string(),
            ServerError::Limited { code, .. } => (*code).to_string(),
            ServerError::FeatureOff(..) => "feature_disabled".to_string(),
        }
    }

    pub fn public_message(&self) -> String {
        match self {
            ServerError::InternalError(_) => "Internal server error".to_string(),
            ServerError::BadGateway => "Bad gateway".to_string(),
            _ => self.to_string(),
        }
    }
}

fn profile_validation_unavailable(findings: &[ProfileValidationFinding]) -> bool {
    findings.iter().any(|finding| {
        matches!(
            finding.code.as_str(),
            "profile_unavailable" | "validator_unavailable"
        )
    })
}

#[derive(Debug, Error)]
pub enum ServerSetupError {
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error("Runtime error: `{0}`")]
    Runtime(String),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
}

/// A JSON request body whose syntax and data errors answer 400 with an [`ErrorResponse`]. A
/// missing JSON content type or a body over the size limit keeps the answer of [`Json`].
#[derive(Clone, Debug)]
pub struct JsonBody<T>(pub T);

impl<T, S> FromRequest<S> for JsonBody<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Response> {
        let rejected = |rejection: JsonRejection| match rejection {
            JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_) => {
                ServerError::BadRequestReason(rejection.body_text()).into_response()
            }
            _ => rejection.into_response(),
        };
        let Json(value) = Json::<T>::from_request(request, state)
            .await
            .map_err(rejected)?;
        Ok(Self(value))
    }
}

/// Marks an answer another service or node gave, which passes as it is.
#[derive(Clone, Copy, Debug)]
pub struct Relayed;

/// Gives the text with which axum refused a query, path or body to `shape`; other answers pass.
/// A text sent on from elsewhere is marked as relayed or a stream without a size.
pub async fn shape_rejection(
    response: Response,
    shape: impl FnOnce(StatusCode, String) -> Response,
) -> Response {
    let status = match response.status() {
        // No route documents 422 for a body that misses a field.
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
        StatusCode::UNSUPPORTED_MEDIA_TYPE => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        _ => return response,
    };
    let plain = (response.headers().get(header::CONTENT_TYPE))
        .is_some_and(|value| value == "text/plain; charset=utf-8");
    let relayed = response.extensions().get::<Relayed>().is_some();
    if !plain || relayed || response.body().size_hint().exact().is_none() {
        return response;
    }
    let text = to_bytes(response.into_body(), usize::MAX).await;
    let text = String::from_utf8_lossy(&text.unwrap_or_default()).into_owned();
    shape(status, text)
}

#[cfg(test)]
mod tests {
    use super::{ErrorResponse, ServerError};
    use aruna_core::metadata::{
        MetadataValidationViolation, ProfileValidationCompleteness, ProfileValidationFinding,
        ProfileValidationSeverity,
    };
    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    #[tokio::test]
    async fn validation_is_structured() {
        let response = ServerError::MetadataValidation(vec![MetadataValidationViolation {
            code: "missing_root_data_entity".to_string(),
            message: "missing root".to_string(),
            pointer: "/@graph".to_string(),
            entity_id: Some("./".to_string()),
        }])
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body: ErrorResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let violations = body.violations.unwrap();
        assert_eq!(violations[0].code, "missing_root_data_entity");
        assert_eq!(violations[0].pointer, "/@graph");
    }

    #[tokio::test]
    async fn validation_error_structured() {
        let finding = |code: &str| ProfileValidationFinding {
            code: code.to_string(),
            severity: ProfileValidationSeverity::Violation,
            focus_node: Some("https://example.test/dataset".to_string()),
            path: Some("http://schema.org/identifier".to_string()),
            rule: "http://www.w3.org/ns/shacl#minCount".to_string(),
            message: "identifier is required".to_string(),
            profile_revision: None,
            completeness: ProfileValidationCompleteness::Complete,
        };
        let rejected =
            ServerError::MetadataProfileValidation(vec![finding("constraint_violation")])
                .into_response();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let body: ErrorResponse =
            serde_json::from_slice(&to_bytes(rejected.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body.code.as_deref(), Some("constraint_violation"));
        let findings = body.findings.expect("structured findings are returned");
        assert_eq!(findings[0].severity, "violation");
        assert_eq!(findings[0].completeness, "complete");

        let unavailable =
            ServerError::MetadataProfileValidation(vec![finding("validator_unavailable")])
                .into_response();
        assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            unavailable.headers().get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("1"))
        );

        // An exhausted validation budget is permanent, not a retryable outage.
        for code in ["validation_limit", "unsupported_constraint"] {
            let permanent =
                ServerError::MetadataProfileValidation(vec![finding(code)]).into_response();
            assert_eq!(permanent.status(), StatusCode::BAD_REQUEST);
            assert!(
                permanent
                    .headers()
                    .get(axum::http::header::RETRY_AFTER)
                    .is_none()
            );
        }
    }

    #[test]
    fn full_storage_retryable() {
        // The storage refused the create before it stored anything, so it can be sent again.
        use aruna_ops_data::metadata::create_document::CreateDocumentError;
        let full =
            CreateDocumentError::StorageError(aruna_core::errors::StorageError::CleanupCapacity);
        let response = ServerError::from(full).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("1"))
        );
    }

    #[tokio::test]
    async fn relayed_text_passes() {
        // Only an own refusal is put into the documented form, not one of another service.
        for relayed in [false, true] {
            let mut refused = (StatusCode::UNPROCESSABLE_ENTITY, "no").into_response();
            if relayed {
                refused.extensions_mut().insert(super::Relayed);
            }
            let shape = |status: StatusCode, _| status.into_response();
            let shaped = super::shape_rejection(refused, shape).await;
            let expected = match relayed {
                true => StatusCode::UNPROCESSABLE_ENTITY,
                false => StatusCode::BAD_REQUEST,
            };
            assert_eq!(shaped.status(), expected);
        }
    }

    #[test]
    fn refused_limit_retries() {
        // The document promises the header on each 429, also where no wait is known.
        let busy = StatusCode::TOO_MANY_REQUESTS;
        let response = ServerError::Refused(busy, "download_capacity", "full".to_string());
        assert_eq!(
            (response.into_response().headers()).get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("1"))
        );
    }

    // A client sends such a change again without asking, since the code says nothing was stored.
    #[test]
    fn busy_dataset_typed() {
        use aruna_ops_data::metadata::update_document::UpdateDocumentError;
        let expected = ulid::Ulid::nil();
        let refused = ServerError::from(UpdateDocumentError::GraphPending { expected });
        assert_eq!(refused.error_code(), "dataset_busy");
        let response = refused.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("1"))
        );
    }

    #[tokio::test]
    async fn busy_node_typed() {
        let busy = aruna_core::metadata::MetadataError::NodeBusy;
        let create = aruna_ops_data::metadata::create_document::CreateDocumentError::from(busy);
        let response = ServerError::from(create).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(axum::http::header::RETRY_AFTER),
            Some(&axum::http::HeaderValue::from_static("5"))
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: ErrorResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.code.as_deref(), Some("node_busy"));
    }

    #[tokio::test]
    async fn plan_conflict_typed() {
        let response =
            ServerError::JobPlanConflict("idempotency key conflict".to_string()).into_response();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: ErrorResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body.code.as_deref(), Some("JobPlanConflict"));
    }

    #[tokio::test]
    async fn gone_typed() {
        let response = ServerError::Gone("the chat was deleted".to_string()).into_response();

        assert_eq!(response.status(), StatusCode::GONE);
        let body: ErrorResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body.code.as_deref(), Some("Gone"));
        assert_eq!(body.error, "the chat was deleted");
    }

    #[tokio::test]
    async fn quota_denial_typed() {
        // The refusal must carry the exact dimension and numbers, not prose.
        use aruna_core::compute::quota::{QuotaDenied, QuotaDimension, QuotaScope};

        let response = ServerError::ComputeQuotaDenied(QuotaDenied {
            scope: QuotaScope::Group,
            dimension: QuotaDimension::CpuCores,
            observed: 30,
            requested: 8,
            limit: 32,
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: ErrorResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body.code.as_deref(), Some("compute_quota_denied"));
        let quota = body.quota.expect("the typed reason is carried in the body");
        assert_eq!(quota.scope, "group");
        assert_eq!(quota.dimension, "cpu_cores");
        assert_eq!((quota.observed, quota.requested, quota.limit), (30, 8, 32));
    }
}
