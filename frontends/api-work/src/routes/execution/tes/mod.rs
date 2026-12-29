//! Routes the GA4GH TES v1 facade and owns the caller authentication and errors its routes share.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod create;
mod info;
mod list;
mod spec;
mod task;
mod view;
mod wire;

pub use self::create::create_task;
pub use self::info::{TesServiceInfo, TesServiceOrganization, TesServiceType, service_info};
pub use self::list::{ListTasksQuery, list_tasks};
#[cfg(any(test, feature = "test-hooks"))]
pub use self::task::cancel_response;
pub use self::task::{ViewQuery, cancel_task, get_task};
pub use self::wire::{
    TesExecutor, TesExecutorLog, TesFileLog, TesFileType, TesInput, TesOutput, TesResources,
    TesState, TesTask, TesTaskLog, TesTaskResponse, TesTasksResponse,
};

use std::sync::Arc;
use std::time::SystemTime;

use crate::routes::routes_at;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_data::s3::access::admit::issued_secs;
use aruna_ops_data::s3::access::get::{GetAccessError, GetAccessOperation};
use aruna_ops_data::s3::access::revoke::{RevokeUserError, RevokeUserOperation};
use aruna_ops_work::jobs::route::JobRouteError;
use aruna_runner::driver::drive;
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use ulid::Ulid;
use utoipa::{OpenApi, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::{require_realm_auth, require_unrestricted_auth};
use crate::error::ServerError;
use crate::server::state::ServerState;
use aruna_ops_identity::auth::bearer_token::AccountDeactivatedOperation;
use aruna_ops_identity::auth::bearer_token::UserCutoffOperation;

/// GA4GH TES version this facade implements.
const TES_VERSION: &str = "1.1.0";
/// Optional tag overriding the caller credential's workspace parent group.
const GROUP_TAG_KEY: &str = "aruna-engine.org/group";
/// Optional tag pinning a backend executor kind.
const EXECUTOR_TAG_KEY: &str = "aruna-engine.org/executor";
/// Names the compute backend a task runs on, next to the executor kind.
const BACKEND_TAG_KEY: &str = "aruna-engine.org/compute-backend";
/// Optional tag carrying the submission idempotency key.
const IDEMPOTENCY_TAG_KEY: &str = "aruna-engine.org/idempotency-key";
/// Optional tag choosing where the task runs: `realm` or `local`.
const TARGET_TAG_KEY: &str = "aruna-engine.org/target";

/// Read-only tags derived at read time from the job and its family. They are
/// never stored, so a task creation naming one of them is refused.
const ID_TAG_KEY: &str = "aruna-engine.org/job-id";
const STATE_TAG_KEY: &str = "aruna-engine.org/logical-state";
const KIND_TAG_KEY: &str = "aruna-engine.org/executor-kind";
const TRANSFER_TAG_KEY: &str = "aruna-engine.org/estimated-transfer-bytes";
/// The node that runs the task, or that holds it while no placement names one.
const NODE_TAG_KEY: &str = "aruna-engine.org/node-id";
/// What a `PAUSED` task waits for: `bucket_key`.
const WAITING_TAG_KEY: &str = "aruna-engine.org/waiting-for";
const DERIVED_TAG_KEYS: [&str; 6] = [
    ID_TAG_KEY,
    STATE_TAG_KEY,
    KIND_TAG_KEY,
    TRANSFER_TAG_KEY,
    NODE_TAG_KEY,
    WAITING_TAG_KEY,
];

#[derive(OpenApi)]
#[openapi(components(schemas(
    TesServiceInfo,
    TesServiceType,
    TesServiceOrganization,
    TesTask,
    TesExecutor,
    TesInput,
    TesOutput,
    TesResources,
    TesFileType,
    TesState,
    TesExecutorLog,
    TesFileLog,
    TesTaskLog,
    TesTaskResponse,
    TesTasksResponse,
    TesErrorPayload
)))]
pub struct TesApiDoc;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    routes_at(
        OpenApiRouter::with_openapi(TesApiDoc::openapi())
            .routes(routes!(info::service_info))
            .routes(routes!(list::list_tasks, create::create_task))
            .routes(routes!(task::get_task)),
        // The `:cancel` action suffix is parsed out of `{id}` by the handler.
        "/ga4gh/tes/v1/tasks/{id}",
        routes!(task::cancel_task),
    )
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(example = json!({"status_code": 404, "msg": "TES task not found"}))]
pub struct TesErrorPayload {
    status_code: u16,
    msg: String,
    /// Machine-readable cause, present only where this facade defines one.
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<String>,
}

#[derive(Debug)]
struct TesCaller {
    auth: AuthContext,
    credential_group: Option<Ulid>,
}

#[derive(Debug)]
struct TesError {
    status: StatusCode,
    message: String,
    code: Option<String>,
}

impl TesError {
    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: "unauthorized".to_string(),
            code: None,
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
            code: None,
        }
    }

    fn coded(status: StatusCode, message: impl Into<String>, code: &str) -> Self {
        Self {
            status,
            message: message.into(),
            code: Some(code.to_string()),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
            code: None,
        }
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: message.into(),
            code: None,
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
            code: None,
        }
    }

    fn from_server(error: ServerError) -> Self {
        match error {
            ServerError::Unauthorized => Self::unauthorized(),
            ServerError::Forbidden => Self::forbidden("forbidden"),
            ServerError::NotFound => Self::not_found("TES task not found"),
            ServerError::InternalError(source) => Self::internal(source.to_string()),
            other => Self {
                status: other.status_code(),
                message: other.public_message(),
                code: None,
            },
        }
    }

    /// Task creation shares the REST submit mapping, so a refusal a TES client
    /// must not retry never reaches it as a retryable 500.
    fn from_submit(error: aruna_core::job_request::SubmitJobError) -> Self {
        Self::from_server(ServerError::from(error))
    }

    fn from_job_route(error: JobRouteError) -> Self {
        match error {
            JobRouteError::Unauthorized => Self::unauthorized(),
            JobRouteError::Forbidden => Self::forbidden("forbidden"),
            JobRouteError::NotFound => Self::not_found("TES task not found"),
            JobRouteError::Unavailable(message) => Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message,
                code: None,
            },
            JobRouteError::Internal(message) => Self::internal(message),
            JobRouteError::Pruned => Self {
                status: StatusCode::GONE,
                message: "TES task was pruned after its retention".to_string(),
                code: None,
            },
        }
    }
}

impl IntoResponse for TesError {
    fn into_response(self) -> Response {
        // Internal detail is logged, never returned to the client.
        let message = if self.status == StatusCode::INTERNAL_SERVER_ERROR {
            tracing::error!(detail = %self.message, "TES internal error");
            "Internal server error".to_string()
        } else {
            self.message
        };
        tes_json_response(
            self.status,
            TesErrorPayload {
                status_code: self.status.as_u16(),
                msg: message,
                code: self.code,
            },
        )
    }
}

fn tes_json_response<T: Serialize>(status: StatusCode, value: T) -> Response {
    let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(axum::body::Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

/// The caller of a TES route; only task creation lets a path-restricted caller in, as
/// `restricted_scope` then bounds what it may start.
async fn authenticate_tes(
    state: &ServerState,
    auth: Option<AuthContext>,
    headers: &HeaderMap,
    restricted: bool,
) -> Result<TesCaller, TesError> {
    let realm_auth = |auth: AuthContext| match restricted {
        true => require_realm_auth(state, Some(auth)),
        false => require_unrestricted_auth(state, Some(auth)),
    };
    if let Some(auth) = auth {
        let auth = realm_auth(auth).map_err(TesError::from_server)?;
        return Ok(TesCaller {
            auth,
            credential_group: None,
        });
    }

    let (access_key, provided_secret) = parse_basic(headers)?;
    let access = match drive(
        GetAccessOperation::new(access_key.clone()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(access) => access,
        Err(GetAccessError::NotFound) => return Err(TesError::unauthorized()),
        Err(error) => return Err(TesError::internal(error.to_string())),
    };
    // The secret is encrypted with this node's issuer-local key, so it opens only for a
    // credential this node issued; a foreign or tampered record never matches.
    let secret_matches = access
        .open_secret(state.credential_encryption_key())
        .is_ok_and(|plaintext| {
            blake3::hash(provided_secret.as_slice()) == blake3::hash(plaintext.as_bytes())
        });
    // The owner may belong to another realm, but an anonymous one of another realm never signs in.
    let anonymous =
        access.user_identity.is_nil() && access.user_identity.realm_id != state.get_realm_id();
    if access.access_key != access_key
        || anonymous
        || access.issued_by != *state.get_node_id().as_bytes()
        || access.is_revoked()
        || access.is_expired(SystemTime::now())
        || !secret_matches
    {
        return Err(TesError::unauthorized());
    }
    // A user deactivated in this realm loses every credential issued before the cutoff.
    let issued = issued_secs(&access.access_key).unwrap_or(0);
    let unavailable = |_| {
        TesError::coded(
            StatusCode::SERVICE_UNAVAILABLE,
            "Revocation state is unavailable",
            "revocation_unavailable",
        )
    };
    let context = state.get_ctx();
    let owner = &access.user_identity;
    let cutoff = drive(
        UserCutoffOperation::new(state.get_realm_id(), owner),
        &context,
    )
    .await
    .map_err(unavailable)?;
    let deactivated = drive(AccountDeactivatedOperation::new(owner), &context)
        .await
        .map_err(unavailable)?;
    if deactivated || cutoff.is_some_and(|cutoff| issued < cutoff) {
        // Deleted at once, so the key stays refused after its cutoff ages out.
        let revoke = RevokeUserOperation::new(access.access_key.clone());
        match drive(revoke, &context).await {
            Ok(_) | Err(RevokeUserError::NotFound) => {}
            Err(error) => tracing::warn!(error = %error, "Failed to delete a refused credential"),
        }
        return Err(TesError::unauthorized());
    }

    let credential_group = access.group_id;
    let auth = realm_auth(AuthContext {
        user_id: access.user_identity,
        realm_id: state.get_realm_id(),
        path_restrictions: access.path_restrictions,
        session: None,
    })
    .map_err(TesError::from_server)?;
    Ok(TesCaller {
        auth,
        credential_group: Some(credential_group),
    })
}

fn parse_basic(headers: &HeaderMap) -> Result<(String, Vec<u8>), TesError> {
    let value = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(TesError::unauthorized)?;
    let mut parts = value.split_ascii_whitespace();
    let (Some(scheme), Some(encoded), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err(TesError::unauthorized());
    };
    if !scheme.eq_ignore_ascii_case("Basic") {
        return Err(TesError::unauthorized());
    }
    let decoded = STANDARD
        .decode(encoded)
        .map_err(|_| TesError::unauthorized())?;
    // Aruna access keys contain a colon, while generated access secrets do not.
    let Some(separator) = decoded.iter().rposition(|byte| *byte == b':') else {
        return Err(TesError::unauthorized());
    };
    let access_key = std::str::from_utf8(&decoded[..separator])
        .map_err(|_| TesError::unauthorized())?
        .to_string();
    let secret = decoded[separator + 1..].to_vec();
    if access_key.is_empty() || secret.is_empty() {
        return Err(TesError::unauthorized());
    }
    Ok((access_key, secret))
}

fn task_in_group(record: &JobRecord, credential_group: Option<Ulid>) -> bool {
    let JobPayload::Execution(spec) = &record.payload else {
        return false;
    };
    credential_group.is_none_or(|credential_group| credential_group == spec.group_id)
}

#[cfg(test)]
mod tests;
