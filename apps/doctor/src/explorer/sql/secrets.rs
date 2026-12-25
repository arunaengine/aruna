//! Decides which stored bytes a query may show and hides secrets inside decoded values.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::keyspaces as names;
use serde_json::Value as Json;

/// What stands in the place of a hidden value.
pub(in crate::explorer) const HIDDEN: &str = "[hidden]";

/// Keyspaces checked to hold no secret: ids, counters, times, digests, names, rules and the text of
/// metadata documents. Any other keyspace keeps its bytes hidden, so a new one starts hidden.
const SHOWN: &[&str] = &[
    names::AUTH_KEYSPACE,
    names::GROUP_KEYSPACE,
    names::OWNER_INDEX_KEYSPACE,
    names::GROUP_UPDATED_KEYSPACE,
    names::RECENT_INDEX_KEYSPACE,
    names::PATH_CLAIM_KEYSPACE,
    names::SUBJECT_INDEX_KEYSPACE,
    names::SUBJECT_CLAIMS_KEYSPACE,
    names::VAULT_RETIRED_KEYSPACE,
    names::CHAT_TOTAL_KEYSPACE,
    names::ASSISTANT_USAGE_KEYSPACE,
    names::SYNC_PLACEMENT_KEYSPACE,
    names::APPLIED_ORDER_KEYSPACE,
    names::PLACEMENT_POLICY_KEYSPACE,
    names::POLICY_CACHE_KEYSPACE,
    names::NODE_SUBJECT_KEYSPACE,
    names::COMPUTE_BACKEND_KEYSPACE,
    names::COMPUTE_DEPARTURE_KEYSPACE,
    names::S3_BUCKET_KEYSPACE,
    names::BUCKET_CREATION_KEYSPACE,
    names::GROUP_ENCRYPTED_KEYSPACE,
    names::TABLE_GROUP_KEYSPACE,
    names::BLOB_HEAD_KEYSPACE,
    names::BLOB_LOCATIONS_KEYSPACE,
    names::MANAGED_COPY_KEYSPACE,
    names::COPY_OWNER_KEYSPACE,
    names::BLOB_RECLAIM_KEYSPACE,
    names::HIDDEN_RESERVATION_KEYSPACE,
    names::CLEANUP_CURSOR_KEYSPACE,
    names::STORAGE_CHECK_KEYSPACE,
    names::CHECK_QUEUE_KEYSPACE,
    names::COVERAGE_COUNT_KEYSPACE,
    names::COUNT_QUEUE_KEYSPACE,
    names::RENAME_TOTAL_KEYSPACE,
    names::TRANSITION_QUEUE_KEYSPACE,
    names::TRANSITION_CLEANUP_KEYSPACE,
    names::FILE_PROOF_KEYSPACE,
    names::USAGE_STATS_KEYSPACE,
    names::BUCKET_STATS_DB,
    names::BUCKET_FREE_INDEX,
    names::DISTRIBUTION_PUBLISHER_KEYSPACE,
    names::PARKED_INDEX_KEYSPACE,
    names::CONTENT_INDEX_KEYSPACE,
    names::UPLOAD_INVENTORY_KEYSPACE,
    names::RANGE_INDEX_KEYSPACE,
    names::RANGE_ACCOUNT_KEYSPACE,
    names::RANGE_COUNTER_KEYSPACE,
    names::SCHEDULE_INDEX_KEYSPACE,
    names::JOB_INDEX_KEYSPACE,
    names::ACTIVE_USER_KEYSPACE,
    names::DEDUP_INDEX_KEYSPACE,
    names::FAMILY_ALIAS_KEYSPACE,
    names::FAMILY_OUTBOX_KEYSPACE,
    names::JOB_RESERVATION_KEYSPACE,
    names::WITNESS_DEADLINE_KEYSPACE,
    names::DEADLINE_INDEX_KEYSPACE,
    names::DEVICE_GRAPH_KEYSPACE,
    names::CRAQLE_TERMS_KEYSPACE,
    names::CRAQLE_QUADS_KEYSPACE,
];

/// Keyspaces that hold key material, credentials, tokens, their hashes or sealed forms of them.
const SECRET: &[&str] = &[
    names::NODE_STATE_KEYSPACE,
    names::NODE_VAULT_KEYSPACE,
    names::ONBOARDING_KEYSPACE,
    names::REALM_CONFIG_KEYSPACE,
    names::DOCUMENT_STATE_KEYSPACE,
    names::DOCUMENT_CONFLICT_KEYSPACE,
    names::SYNC_OUTBOX_KEYSPACE,
    names::APPLIED_SYNC_KEYSPACE,
    names::SYNC_QUARANTINE_KEYSPACE,
    names::ADMIN_WAITING_KEYSPACE,
    names::USER_SESSION_KEYSPACE,
    names::USER_ACCESS_KEYSPACE,
    names::S3_SESSION_KEYSPACE,
    names::VAULT_REVISION_KEYSPACE,
    names::OWNER_SECRETS_KEYSPACE,
    names::ASSISTANT_PROVIDER_KEYSPACE,
    names::CENTRAL_ASSISTANT_KEYSPACE,
    names::STORAGE_BACKEND_KEYSPACE,
    names::BACKEND_INDEX_KEYSPACE,
    names::CONNECTOR_SECRET_KEYSPACE,
    names::LINK_SECRET_KEYSPACE,
    names::EMAIL_SETTINGS_KEYSPACE,
    names::WEBHOOK_SETTINGS_KEYSPACE,
    names::SHARE_LINK_KEYSPACE,
    names::KEY_COPY_KEYSPACE,
    names::ABE_PARAMETERS_KEYSPACE,
    names::ABE_EPOCH_KEYSPACE,
    names::ABE_ENVELOPE_KEYSPACE,
    names::ABE_VERSION_KEYSPACE,
    names::ABE_ARCHIVE_KEYSPACE,
    names::ABE_REQUEST_KEYSPACE,
    names::ABE_GRANT_KEYSPACE,
    names::ABE_PENDING_KEYSPACE,
    names::ABE_COPY_KEYSPACE,
    names::VFS_WATCH_KEYSPACE,
    names::JOB_KEYSPACE,
    names::FAMILY_RECORD_KEYSPACE,
    names::FAMILY_PENDING_KEYSPACE,
    names::FAMILY_CONFLICT_KEYSPACE,
    names::LAUNCH_RECORD_KEYSPACE,
    names::ATTEMPT_CONTROL_KEYSPACE,
];

/// Parts of a field name that mark its value as a secret.
const SECRET_PARTS: &[&str] = &[
    "secret",
    "token",
    "password",
    "private",
    "credential",
    "ticket",
    "signing",
    "delegation",
    "cipher",
    "nonce",
    "pem",
    "value_hex",
];

/// Why the stored bytes of `keyspace` stay hidden, or `None` when a query may show them.
pub(super) fn hidden_reason(keyspace: &str) -> Option<&'static str> {
    if SECRET.contains(&keyspace) {
        Some("holds keys, credentials, tokens or sealed secrets")
    } else if SHOWN.contains(&keyspace) {
        None
    } else {
        Some("may hold text or payloads of users and nodes, which can carry a secret")
    }
}

/// Hides every secret inside a decoded value. Answers whether it hid one.
pub(in crate::explorer) fn hide_secrets(value: &mut Json) -> bool {
    let mut hid = false;
    match value {
        Json::Object(fields) => {
            for (name, field) in fields {
                let name = name.to_lowercase();
                if SECRET_PARTS.iter().any(|part| name.contains(part)) && !field.is_null() {
                    *field = Json::String(HIDDEN.to_string());
                    hid = true;
                } else {
                    hid |= hide_secrets(field);
                }
            }
        }
        // Not `any`, which would stop at the first secret and show the next one.
        Json::Array(items) => {
            for item in items {
                hid |= hide_secrets(item);
            }
        }
        Json::String(text) => {
            let shown = hide_logins(text);
            hid = shown != *text;
            *text = shown;
        }
        _ => {}
    }
    hid
}

/// Hides the login and the query of every URL in `text`: signed links carry their token there.
pub(super) fn hide_logins(text: &str) -> String {
    let words = text.split_inclusive(|part: char| part.is_whitespace() || "\"'<>".contains(part));
    words.map(hide_login).collect()
}

fn hide_login(word: &str) -> String {
    let Some((scheme, rest)) = word.split_once("://") else {
        return word.to_string();
    };
    let host = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (host, path) = rest.split_at(host);
    let host = match host.rsplit_once('@') {
        Some((_, host)) => format!("{HIDDEN}@{host}"),
        None => host.to_string(),
    };
    let Some((path, query)) = path.split_once('?') else {
        return format!("{scheme}://{host}{path}");
    };
    let end = query.trim_end_matches(|part: char| part.is_whitespace() || "\"'<>".contains(part));
    format!("{scheme}://{host}{path}?{HIDDEN}{}", &query[end.len()..])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeSet;

    #[test]
    fn keyspace_rules_disjoint() {
        let known: BTreeSet<_> = names::KEYSPACE_CATALOG.iter().collect();
        let shown: BTreeSet<_> = SHOWN.iter().collect();
        let secret: BTreeSet<_> = SECRET.iter().collect();
        assert_eq!(shown.len(), SHOWN.len());
        assert_eq!(secret.len(), SECRET.len());
        assert!(shown.is_disjoint(&secret));
        assert!(shown.is_subset(&known));
        assert!(secret.is_subset(&known));
        assert!(hidden_reason("a keyspace of a later release").is_some());
    }

    #[test]
    fn hides_nested_secrets() {
        let mut value = json!({
            "name": "node", "api_token": "abc", "refresh_ticket": null,
            "steps": [{ "realm_private_key_pem": "abc" }, { "count": 2 }, { "token": 7 }],
        });
        assert!(hide_secrets(&mut value));
        let expected = json!({
            "name": "node", "api_token": HIDDEN, "refresh_ticket": null,
            "steps": [{ "realm_private_key_pem": HIDDEN }, { "count": 2 }, { "token": HIDDEN }],
        });
        assert_eq!(value, expected);
        assert!(!hide_secrets(&mut json!({ "size": 1, "path": "a?b" })));
    }

    #[test]
    fn hides_url_logins() {
        let shown = hide_logins("GET https://me:pw@host/a?sig=abc failed at \"s3://b/k?x=1\"");
        assert_eq!(
            shown,
            "GET https://[hidden]@host/a?[hidden] failed at \"s3://b/k?[hidden]\""
        );
        assert_eq!(hide_logins("https://host/a"), "https://host/a");
    }
}
