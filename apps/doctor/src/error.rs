//! Defines the doctor's top level error type, the conversions into it and its printed text.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::explorer::ExplorerError;
use aruna_config::SetupError;
use aruna_config::portal::PortalArtifactError;
use aruna_core::onboarding::OnboardingSecretError;
use aruna_ops_identity::auth::create_token::CreateTokenError;
use aruna_ops_identity::node_layout::LayoutError;
use aruna_storage::errors::StorageLibError;
use aruna_storage::snapshot::SnapshotError;
use thiserror::Error;
use tokio::task::JoinError;

#[derive(Error, Debug)]
pub enum CliError {
    #[error(transparent)]
    UlidConversion(#[from] ulid::DecodeError),
    #[error(transparent)]
    CreateTokenError(#[from] CreateTokenError),
    #[error(transparent)]
    JwtTokenError(#[from] jsonwebtoken::errors::Error),
    #[error(transparent)]
    Base64DecodeError(#[from] base64::DecodeError),
    #[error(transparent)]
    Ed25519Error(#[from] ed25519_dalek::ed25519::Error),
    #[error(transparent)]
    PCKSError(#[from] ed25519_dalek::pkcs8::Error),
    #[error(transparent)]
    SPKIError(#[from] ed25519_dalek::pkcs8::spki::Error),
    #[error(transparent)]
    JsonError(#[from] serde_json::Error),
    #[error(transparent)]
    ReqwestError(#[from] reqwest::Error),
    #[error("request to {url} failed")]
    InfoRequest {
        url: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("iroh check failed during {step}: {message}")]
    IrohCheck { step: &'static str, message: String },
    #[error(transparent)]
    DotenvError(#[from] dotenvy::Error),
    #[error(transparent)]
    OnboardingSecretError(#[from] OnboardingSecretError),
    #[error(transparent)]
    AddrParseError(#[from] std::net::AddrParseError),
    #[error(transparent)]
    ParseIntError(#[from] std::num::ParseIntError),
    #[error(transparent)]
    SetupError(#[from] Box<SetupError>),
    #[error(transparent)]
    FjallError(#[from] fjall::Error),
    #[error(transparent)]
    StorageError(#[from] StorageLibError),
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error(transparent)]
    SnapshotError(#[from] SnapshotError),
    #[error(transparent)]
    TokioJoinError(#[from] JoinError),
    #[error(transparent)]
    ExplorerError(#[from] ExplorerError),
    #[error(transparent)]
    PortalArtifactError(#[from] PortalArtifactError),
    #[error("invalid backends file: {0}")]
    BackendsFile(String),
    #[error("portal config value {0} is required")]
    MissingPortalConfig(&'static str),
    #[error("no prerelease in {repo} contains portal artifact {asset}")]
    PortalArtifactMissing {
        repo: &'static str,
        asset: &'static str,
    },
    #[error("OIDC provider '{0}' is not configured")]
    OidcNotFound(String),
    #[error(
        "{0} rows match no known shape and were left unchanged; see unknown_rows. The layout number \
         stays unwritten: {MIGRATE_FAILED}"
    )]
    UnknownRows(usize),
    #[error(
        "{0} secrets could not be opened and were left unchanged; see secrets_skipped. The layout \
         number stays unwritten: {MIGRATE_FAILED}"
    )]
    SkippedSecrets(usize),
    #[error("migration failed: {0}. The layout number stays unwritten: {MIGRATE_FAILED}")]
    MigrateFailed(#[source] ExplorerError),
    #[error(
        "the node database cannot be used: {0}. Run `aruna-doctor migrate` of this release on \
         older data first, and use the newer release for newer data"
    )]
    Layout(#[from] LayoutError),
    #[error(
        "no node database found at {0}. Check DATABASE_DIR: it must name the database folder of \
         an existing node"
    )]
    MissingDatabase(String),
}

/// The text of a failed command: the error, then each cause on its own line. A cause whose text
/// the error above it already shows, as in `{0}` messages, is not repeated.
pub(crate) fn error_text(error: &dyn std::error::Error) -> String {
    let mut text = format!("error: {error}");
    let mut shown = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let line = cause.to_string();
        if !shown.contains(&line) {
            text.push_str("\n  caused by: ");
            text.push_str(&line);
        }
        shown = line;
        source = cause.source();
    }
    text
}

/// The way out of a migration that did not finish, as the upgrade guide describes it.
const MIGRATE_FAILED: &str = "keep the new release stopped, restore the backup taken before the \
     upgrade, start the previous release on it and report the rows (docs/deployment.md, \
     \"Upgrading to a new pinned release\")";

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Error)]
    #[error("request to http://node/info failed")]
    struct RequestFailed(#[source] ConnectFailed);

    #[derive(Debug, Error)]
    #[error("tcp connect error")]
    struct ConnectFailed(#[source] std::io::Error);

    #[test]
    fn prints_bare_error() {
        let error = CliError::MissingDatabase("/data".to_string());
        assert_eq!(
            error_text(&error),
            "error: no node database found at /data. Check DATABASE_DIR: it must name the \
             database folder of an existing node"
        );
    }

    #[test]
    fn prints_each_cause() {
        let refused = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        let error = RequestFailed(ConnectFailed(refused));
        assert_eq!(
            error_text(&error),
            "error: request to http://node/info failed\n  caused by: tcp connect error\n  caused \
             by: refused"
        );
    }

    #[test]
    fn skips_shown_cause() {
        let error = CliError::Layout(LayoutError::NeedsNewer {
            stored: 2,
            expected: 1,
        });
        assert_eq!(
            error_text(&error),
            "error: the node database cannot be used: the database holds layout 2, newer than \
             layout 1 of this build. Run `aruna-doctor migrate` of this release on older data \
             first, and use the newer release for newer data"
        );
    }
}
