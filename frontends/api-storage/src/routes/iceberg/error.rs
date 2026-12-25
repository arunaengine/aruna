//! The Iceberg REST error model: a status and an `error` object with a message, an exception type
//! clients branch on, and the code; REST refusals map onto it and back.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::error::ServerError;

/// An Iceberg REST error: the status and the `error` object clients read.
#[derive(Debug)]
pub(crate) struct IcebergError {
    pub(super) status: StatusCode,
    kind: &'static str,
    pub(super) message: String,
}

impl IcebergError {
    pub(super) fn new(status: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            kind,
            message: message.into(),
        }
    }

    pub(super) fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "BadRequestException", message)
    }

    pub(super) fn missing(kind: &'static str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, kind, message)
    }

    pub(super) fn conflict(kind: &'static str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, kind, message)
    }

    /// A refusal the same request may not meet later, such as a busy worker pool.
    pub(super) fn unavailable(message: impl Into<String>) -> Self {
        let kind = "ServiceUnavailableException";
        Self::new(StatusCode::SERVICE_UNAVAILABLE, kind, message)
    }
}

impl From<ServerError> for IcebergError {
    fn from(error: ServerError) -> Self {
        error.log_internal();
        let status = error.status_code();
        let kind = match status {
            StatusCode::BAD_REQUEST => "BadRequestException",
            StatusCode::UNAUTHORIZED => "NotAuthorizedException",
            StatusCode::FORBIDDEN => "ForbiddenException",
            StatusCode::NOT_FOUND => "NoSuchWarehouseException",
            StatusCode::CONFLICT => "CommitFailedException",
            StatusCode::SERVICE_UNAVAILABLE => "ServiceUnavailableException",
            _ => "InternalServerError",
        };
        Self::new(status, kind, error.public_message())
    }
}

/// A catalog refusal on a REST route, such as SQL naming an Iceberg table.
impl From<IcebergError> for ServerError {
    fn from(error: IcebergError) -> Self {
        ServerError::Refused(error.status, error.kind, error.message)
    }
}

impl IntoResponse for IcebergError {
    fn into_response(self) -> Response {
        let body = json!({ "error": {
            "message": self.message,
            "type": self.kind,
            "code": self.status.as_u16(),
        }});
        (self.status, Json(body)).into_response()
    }
}

pub(super) type Answer<T> = Result<T, IcebergError>;

pub(super) fn internal(error: impl std::fmt::Display) -> IcebergError {
    ServerError::InternalError(error.to_string().into()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_internal_cause() {
        let logs = aruna_test_harness::logs::logged(|| {
            let error = internal("the worker answered another task");
            assert_eq!(error.message, "Internal server error");
        });
        assert!(logs.contains("the worker answered another task"), "{logs}");
    }
}
