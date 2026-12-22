//! Parses the operator's blob backends file and resolves per-backend credentials.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::structs::storage::backends::{BackendsFile, NodeBackendsConfig};
use aruna_core::structs::storage::blob::{BackendConfig, BlobTimeoutConfig};

use super::SettingsEnv;
use super::env::invalid_config_value;
use crate::SetupError;

/// Environment token a backend name maps to. The mapping is lossy, so callers
/// must reject two names that share a token before reading any credential.
fn credential_token(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Per-backend S3 credentials. The backends file never holds secrets; this is
/// the one lookup a node-local vault will replace later.
fn backend_credentials(env: &dyn SettingsEnv, name: &str) -> Option<(String, String)> {
    let upper = credential_token(name);
    let key = env.var(&format!("BLOB_BACKEND_{upper}_ACCESS_KEY_ID"))?;
    let secret = env.var(&format!("BLOB_BACKEND_{upper}_SECRET_ACCESS_KEY"))?;
    Some((key, secret))
}

/// Refuses a file where two backends would read the same credential variables,
/// which would let one backend authenticate with another's account.
pub(super) fn reject_token_clashes(
    names: impl Iterator<Item = String>,
    variables: impl Fn(&str) -> String,
) -> Result<(), SetupError> {
    let mut seen: BTreeMap<String, String> = BTreeMap::new();
    for name in names {
        let token = credential_token(&name);
        if let Some(other) = seen.insert(token.clone(), name.clone()) {
            return Err(invalid_config_value(
                "BLOB_BACKENDS_PATH",
                format!("{other}, {name}"),
                format!("both backends resolve to {}", variables(&token)),
            ));
        }
    }
    Ok(())
}

/// Reads the operator's backends file, or synthesises the implicit single
/// filesystem backend so a zero-config node keeps working.
pub(super) fn load_backends_config(
    env: &dyn SettingsEnv,
    implicit: BackendConfig,
    timeouts: BlobTimeoutConfig,
) -> Result<NodeBackendsConfig, SetupError> {
    let Some(path) = env.var("BLOB_BACKENDS_PATH") else {
        return Ok(NodeBackendsConfig::single(implicit));
    };
    let text = std::fs::read_to_string(&path)?;
    let file = BackendsFile::parse(&text)?;
    reject_token_clashes(file.backend.keys().cloned(), |token| {
        format!("BLOB_BACKEND_{token}_* credentials")
    })?;
    reject_token_clashes(file.compute.keys().cloned(), |token| {
        format!("the environment token {token}")
    })?;
    // Dormant until the fencing, site and tenant checks exist; refused before any destination
    // is resolved, since only the node can reach a runtime.
    if !file.compute.is_empty() {
        return Err(invalid_config_value(
            "BLOB_BACKENDS_PATH",
            path,
            "configured compute backends are not enabled yet; remove the [compute] tables",
        ));
    }
    let resolved = file.resolve(&|name| backend_credentials(env, name), timeouts)?;
    Ok(resolved.with_implicit(implicit))
}
