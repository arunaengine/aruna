//! User registration and token answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt;

use aruna_core::structs::identity::user::User;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct RegisterUserRequest {
    pub onboarding_secret: Option<String>,
    /// Create a new account although an account with this email or name exists.
    #[serde(default)]
    pub create_new: bool,
    /// Optional OIDC access token used on first sign-in to fill missing claims from
    /// the provider's `userinfo_endpoint`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
}

impl fmt::Debug for RegisterUserRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RegisterUserRequest")
            .field(
                "onboarding_secret",
                &self.onboarding_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("create_new", &self.create_new)
            .field(
                "access_token",
                &self.access_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RegisterUserResponse {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GetTokenResponse {
    pub token: String,
}

impl From<User> for RegisterUserResponse {
    fn from(value: User) -> Self {
        RegisterUserResponse {
            name: value.name,
            id: value.user_id.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RegisterUserRequest;

    #[test]
    fn redacts_registration_secrets() {
        let request = RegisterUserRequest {
            onboarding_secret: Some("super-secret-onboarding".into()),
            create_new: false,
            access_token: Some("super-secret-access-token".into()),
        };
        let rendered = format!("{request:?}");
        assert!(!rendered.contains("super-secret-onboarding"));
        assert!(!rendered.contains("super-secret-access-token"));
        assert!(rendered.contains("<redacted>"));
    }
}
