//! Checks a tenant backend's config against the allowed keys for its backend kind.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::endpoint_screening;
use aruna_core::structs::storage::backends::ImportRoot;
use aruna_core::structs::storage::blob::ensure_confined_path;
use aruna_core::structs::storage::group_backend::{
    BUCKET_DELETE, GroupBackendKind, GroupStorage, plain_folder,
};
use aruna_core::types::GroupId;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use thiserror::Error;

/// Config keys are matched against a closed allowlist of canonical spellings.
/// A denylist is unenforceable: opendal lowercases keys, accepts a wide serde
/// alias set, and silently drops what it does not know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupBackendRules {
    pub required_public: &'static [&'static str],
    pub allowed_public: &'static [&'static str],
    pub allowed_secret: &'static [&'static str],
    /// Every one of these secrets is mandatory.
    pub required_secret: &'static [&'static str],
    /// At least one of these secrets is mandatory.
    pub one_of_secret: &'static [&'static str],
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GroupBackendError {
    #[error("backend name must not be empty")]
    EmptyName,
    #[error("config key `{key}` must not be empty")]
    EmptyValue { key: String },
    #[error("config key `{key}` is set twice")]
    DuplicateKey { key: String },
    #[error("public config key `{key}` is not allowed for backend kind `{kind}`")]
    UnknownPublicKey { kind: GroupBackendKind, key: String },
    #[error("secret config key `{key}` is not allowed for backend kind `{kind}`")]
    UnknownSecretKey { kind: GroupBackendKind, key: String },
    #[error("missing required public config key `{key}` for backend kind `{kind}`")]
    MissingPublicKey { kind: GroupBackendKind, key: String },
    #[error("backend kind `{kind}` requires secret `{key}`")]
    MissingSecret { kind: GroupBackendKind, key: String },
    #[error("backend kind `{kind}` requires one of the secrets `{keys}`")]
    MissingEitherSecret {
        kind: GroupBackendKind,
        keys: String,
    },
    #[error("endpoint `{0}` must be an https url")]
    InsecureEndpoint(String),
    #[error("endpoint `{0}` must be spelled as the http client parses it")]
    AmbiguousEndpoint(String),
    #[error("bucket `{0}` must not contain `/`, `\\`, `?`, `#` or `@`")]
    UnsafeBucket(String),
    #[error("root `{0}` must be a relative path without parent components")]
    UnsafeRoot(String),
    #[error("`force_path_style` must be `true` or `false`")]
    InvalidBool,
    #[error("`{0}` needs an S3 storage without a fixed bucket")]
    SplitOnly(String),
    #[error("`bucket_delete` must be `keep` or `delete_empty`")]
    InvalidDelete,
    #[error("`{0}` is fixed after create; register a new backend instead")]
    Immutable(String),
    #[error("folder `{0}` must be relative and end with `/`, without empty, `.` or `..` names")]
    UnsafeFolder(String),
    #[error("import root `{0}` is not offered to this group on this node")]
    UnknownRoot(String),
}

/// The normalized, storable configs: keys lowercased so the record matches what
/// opendal will actually read.
#[derive(Clone, PartialEq, Eq)]
pub struct NormalizedConfig {
    pub public: HashMap<String, String>,
    pub secret: HashMap<String, String>,
}

/// Shows the names of the secret settings, never their values.
impl std::fmt::Debug for NormalizedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: BTreeSet<_> = self.secret.keys().collect();
        f.debug_struct("NormalizedConfig")
            .field("public", &self.public)
            .field("secret_names", &names)
            .finish()
    }
}

/// Keys that name the physical store. Stored locations record the path below
/// `root` only, and neither the kind nor the endpoint, so changing one of these
/// would silently redirect every object already stamped with the backend.
const fn identity_keys(kind: GroupBackendKind) -> &'static [&'static str] {
    match kind {
        GroupBackendKind::S3 | GroupBackendKind::Gcs => &["endpoint", "bucket", "root"],
        GroupBackendKind::Azblob => &["endpoint", "container", "account_name", "root"],
        GroupBackendKind::Azdls => &["endpoint", "filesystem", "account_name", "root"],
        GroupBackendKind::B2 => &["bucket", "bucket_id", "root"],
        GroupBackendKind::Fs => &["root", "folder"],
    }
}

/// An update changes credentials and the name only; the store it points at must
/// stay the one the existing objects were written to.
pub fn check_identity(
    existing: &GroupStorage,
    kind: GroupBackendKind,
    public: &HashMap<String, String>,
) -> Result<(), GroupBackendError> {
    if existing.kind != kind {
        return Err(GroupBackendError::Immutable("type".to_string()));
    }
    for key in identity_keys(kind) {
        if existing.public_config.get(*key) != public.get(*key) {
            return Err(GroupBackendError::Immutable((*key).to_string()));
        }
    }
    Ok(())
}

pub const fn rules_for_kind(kind: GroupBackendKind) -> GroupBackendRules {
    match kind {
        // `role_arn`, `session_token` and every `disable_*` toggle are absent on
        // purpose: they hand the request back to the node's ambient chain.
        // Without `bucket` each rule names its own bucket.
        GroupBackendKind::S3 => GroupBackendRules {
            required_public: &["endpoint"],
            allowed_public: &[
                "endpoint",
                "bucket",
                "region",
                "root",
                "force_path_style",
                BUCKET_DELETE,
            ],
            allowed_secret: &["access_key_id", "secret_access_key"],
            required_secret: &["access_key_id", "secret_access_key"],
            one_of_secret: &[],
        },
        // `credential_path` and `service_account` are absent: both resolve
        // node-local identity rather than the tenant's.
        GroupBackendKind::Gcs => GroupBackendRules {
            required_public: &["bucket"],
            allowed_public: &["bucket", "root", "endpoint"],
            allowed_secret: &["credential"],
            required_secret: &["credential"],
            one_of_secret: &[],
        },
        // Static credentials prevent ambient discovery; Opendal enables shared keys with an account.
        GroupBackendKind::Azblob => GroupBackendRules {
            required_public: &["endpoint", "container", "account_name"],
            allowed_public: &["endpoint", "container", "root", "account_name"],
            allowed_secret: &["account_key", "sas_token"],
            required_secret: &[],
            one_of_secret: &["account_key", "sas_token"],
        },
        // `authority_host` is absent: it redirects the OAuth token request to a
        // tenant-chosen host.
        GroupBackendKind::Azdls => GroupBackendRules {
            required_public: &["endpoint", "filesystem", "account_name"],
            allowed_public: &["endpoint", "filesystem", "root", "account_name"],
            allowed_secret: &["account_key", "sas_token"],
            required_secret: &[],
            one_of_secret: &["account_key", "sas_token"],
        },
        GroupBackendKind::B2 => GroupBackendRules {
            required_public: &["bucket", "bucket_id"],
            allowed_public: &["bucket", "bucket_id", "root"],
            allowed_secret: &["application_key_id", "application_key"],
            required_secret: &["application_key_id", "application_key"],
            one_of_secret: &[],
        },
        // `root` names an import root of this node, never a path; there are no secrets.
        GroupBackendKind::Fs => GroupBackendRules {
            required_public: &["root"],
            allowed_public: &["root", "folder"],
            allowed_secret: &[],
            required_secret: &[],
            one_of_secret: &[],
        },
    }
}

/// A local folder names an import root of this node that lists the group.
pub fn check_import_root(
    kind: GroupBackendKind,
    public: &HashMap<String, String>,
    group_id: GroupId,
    roots: &BTreeMap<String, ImportRoot>,
) -> Result<(), GroupBackendError> {
    if kind != GroupBackendKind::Fs {
        return Ok(());
    }
    let name = public.get("root").cloned().unwrap_or_default();
    match roots.get(&name) {
        Some(root) if root.allows(group_id) => Ok(()),
        _ => Err(GroupBackendError::UnknownRoot(name)),
    }
}

const DEFAULT_S3_REGION: &str = "us-east-1";

pub fn validate_backend_input(
    name: &str,
    kind: GroupBackendKind,
    public_config: &HashMap<String, String>,
    secret_config: &HashMap<String, String>,
) -> Result<NormalizedConfig, GroupBackendError> {
    if name.trim().is_empty() {
        return Err(GroupBackendError::EmptyName);
    }

    let rules = rules_for_kind(kind);
    let mut public = normalize(public_config, rules.allowed_public, |key| {
        GroupBackendError::UnknownPublicKey { kind, key }
    })?;
    let secret = normalize(secret_config, rules.allowed_secret, |key| {
        GroupBackendError::UnknownSecretKey { kind, key }
    })?;
    // Both S3 clients need a signing region; the stored default keeps them in step.
    if kind == GroupBackendKind::S3 {
        public
            .entry("region".to_string())
            .or_insert_with(|| DEFAULT_S3_REGION.to_string());
    }

    for key in rules.required_public {
        if !public.contains_key(*key) {
            return Err(GroupBackendError::MissingPublicKey {
                kind,
                key: (*key).to_string(),
            });
        }
    }
    for key in rules.required_secret {
        if !secret.contains_key(*key) {
            return Err(GroupBackendError::MissingSecret {
                kind,
                key: (*key).to_string(),
            });
        }
    }
    if !rules.one_of_secret.is_empty()
        && !rules
            .one_of_secret
            .iter()
            .any(|key| secret.contains_key(*key))
    {
        return Err(GroupBackendError::MissingEitherSecret {
            kind,
            keys: rules.one_of_secret.join("`, `"),
        });
    }

    if let Some(endpoint) = public.get("endpoint") {
        if !endpoint.starts_with("https://") {
            return Err(GroupBackendError::InsecureEndpoint(endpoint.clone()));
        }
        if !endpoint_screening::is_canonical(endpoint) {
            return Err(GroupBackendError::AmbiguousEndpoint(endpoint.clone()));
        }
    }
    if let Some(bucket) = public.get("bucket")
        && endpoint_screening::breaks_authority(bucket)
    {
        return Err(GroupBackendError::UnsafeBucket(bucket.clone()));
    }
    if let Some(root) = public.get("root").filter(|_| kind != GroupBackendKind::Fs)
        && ensure_confined_path(Path::new(root.trim_start_matches('/'))).is_err()
    {
        return Err(GroupBackendError::UnsafeRoot(root.clone()));
    }
    if let Some(folder) = public.get("folder")
        && !plain_folder(folder)
    {
        return Err(GroupBackendError::UnsafeFolder(folder.clone()));
    }
    if let Some(value) = public.get("force_path_style")
        && value.parse::<bool>().is_err()
    {
        return Err(GroupBackendError::InvalidBool);
    }
    let splits = kind == GroupBackendKind::S3 && !public.contains_key("bucket");
    if !splits && public.contains_key(BUCKET_DELETE) {
        return Err(GroupBackendError::SplitOnly(BUCKET_DELETE.to_string()));
    }
    if let Some(mode) = public.get(BUCKET_DELETE)
        && !matches!(mode.as_str(), "keep" | "delete_empty")
    {
        return Err(GroupBackendError::InvalidDelete);
    }

    Ok(NormalizedConfig { public, secret })
}

/// Lowercases keys before matching, so no alias trap slips through on casing,
/// and rejects two spellings of one key rather than letting opendal pick.
fn normalize(
    config: &HashMap<String, String>,
    allowed: &'static [&'static str],
    unknown: impl Fn(String) -> GroupBackendError,
) -> Result<HashMap<String, String>, GroupBackendError> {
    let allowed: HashSet<_> = allowed.iter().copied().collect();
    let mut normalized = HashMap::with_capacity(config.len());
    for (key, value) in config {
        let key = key.trim().to_ascii_lowercase();
        if !allowed.contains(key.as_str()) {
            return Err(unknown(key));
        }
        if value.trim().is_empty() {
            return Err(GroupBackendError::EmptyValue { key });
        }
        if normalized.insert(key.clone(), value.clone()).is_some() {
            return Err(GroupBackendError::DuplicateKey { key });
        }
    }
    Ok(normalized)
}

#[cfg(test)]
mod pure_tests {
    use super::{GroupBackendError, check_import_root, validate_backend_input};
    use aruna_core::structs::storage::backends::ImportRoot;
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    use std::collections::BTreeMap;
    use std::collections::HashMap;

    fn config(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    fn s3_public() -> HashMap<String, String> {
        config(&[("endpoint", "https://s3.example.com"), ("bucket", "data")])
    }

    fn s3_secret() -> HashMap<String, String> {
        config(&[("access_key_id", "id"), ("secret_access_key", "key")])
    }

    #[test]
    fn config_debug_hidden() {
        let normalized = super::NormalizedConfig {
            public: s3_public(),
            secret: config(&[("secret_access_key", "hidden-value")]),
        };
        assert!(!format!("{normalized:?}").contains("hidden-value"));
    }

    #[test]
    fn accepts_minimal_s3() {
        let normalized =
            validate_backend_input("tenant", GroupBackendKind::S3, &s3_public(), &s3_secret())
                .unwrap();

        let mut expected = s3_public();
        expected.insert("region".to_string(), "us-east-1".to_string());
        assert_eq!(normalized.public, expected);
        assert_eq!(normalized.secret, s3_secret());
    }

    #[test]
    fn keeps_given_region() {
        let mut public = s3_public();
        public.insert("region".to_string(), "eu-central-1".to_string());

        let normalized =
            validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret()).unwrap();

        assert_eq!(normalized.public, public);
    }

    #[test]
    fn accepts_bucketless_s3() {
        let public = config(&[("endpoint", "https://s3.example.com")]);
        assert!(validate_backend_input("lab", GroupBackendKind::S3, &public, &s3_secret()).is_ok());

        // Aruna sets the default bucket itself, never from a request.
        let mut managed = public.clone();
        managed.insert("default_bucket".to_string(), "lab".to_string());
        assert_eq!(
            validate_backend_input("lab", GroupBackendKind::S3, &managed, &s3_secret()),
            Err(GroupBackendError::UnknownPublicKey {
                kind: GroupBackendKind::S3,
                key: "default_bucket".to_string(),
            })
        );
        // Nor may a request say that the servers confirmed a place.
        for key in ["place:", "place:lab"] {
            let mut public = s3_public();
            public.insert(key.to_string(), "{}".to_string());
            let refused =
                validate_backend_input("lab", GroupBackendKind::S3, &public, &s3_secret());
            assert!(matches!(
                refused,
                Err(GroupBackendError::UnknownPublicKey { .. })
            ));
        }
    }

    #[test]
    fn checks_bucket_mapping() {
        let mut public = config(&[
            ("endpoint", "https://s3.example.com"),
            ("bucket_delete", "delete_empty"),
        ]);
        assert!(validate_backend_input("lab", GroupBackendKind::S3, &public, &s3_secret()).is_ok());

        public.insert("bucket_delete".to_string(), "always".to_string());
        assert_eq!(
            validate_backend_input("lab", GroupBackendKind::S3, &public, &s3_secret()),
            Err(GroupBackendError::InvalidDelete)
        );
        // The group default sets the bucket template; registration takes no prefix.
        public.insert("bucket_delete".to_string(), "keep".to_string());
        public.insert("bucket_prefix".to_string(), "team-a-".to_string());
        assert!(
            validate_backend_input("lab", GroupBackendKind::S3, &public, &s3_secret()).is_err()
        );

        // A fixed bucket holds every path, so there is no provider bucket to map.
        let mut fixed = s3_public();
        fixed.insert("bucket_delete".to_string(), "keep".to_string());
        assert_eq!(
            validate_backend_input("lab", GroupBackendKind::S3, &fixed, &s3_secret()),
            Err(GroupBackendError::SplitOnly("bucket_delete".to_string()))
        );
    }

    #[test]
    fn rejects_alias_traps() {
        // Every one of these is an opendal alias for an ambient-credential path.
        let traps: [(GroupBackendKind, &str, &str); 10] = [
            (GroupBackendKind::S3, "token", "t"),
            (GroupBackendKind::S3, "aws_session_token", "t"),
            (GroupBackendKind::S3, "session_token", "t"),
            (GroupBackendKind::S3, "role_arn", "arn:aws:iam::1:role/x"),
            (GroupBackendKind::S3, "skip_signature", "true"),
            (GroupBackendKind::S3, "disable_config_load", "false"),
            (
                GroupBackendKind::Gcs,
                "google_application_credentials",
                "/x",
            ),
            (GroupBackendKind::Gcs, "credential_path", "/x"),
            (GroupBackendKind::Gcs, "service_account", "a@b.iam"),
            (GroupBackendKind::Azdls, "authority_host", "https://evil"),
        ];

        for (kind, key, value) in traps {
            let mut public = kind_public(kind);
            public.insert(key.to_string(), value.to_string());
            let error =
                validate_backend_input("tenant", kind, &public, &kind_secret(kind)).unwrap_err();
            assert!(
                matches!(error, GroupBackendError::UnknownPublicKey { .. }),
                "{key} on {kind} was not rejected: {error}"
            );

            let mut secret = kind_secret(kind);
            secret.insert(key.to_string(), value.to_string());
            let error =
                validate_backend_input("tenant", kind, &kind_public(kind), &secret).unwrap_err();
            assert!(
                matches!(error, GroupBackendError::UnknownSecretKey { .. }),
                "{key} secret on {kind} was not rejected: {error}"
            );
        }
    }

    #[test]
    fn rejects_uppercase_alias() {
        // Opendal lowercases keys, so the allowlist has to as well.
        let mut public = s3_public();
        public.insert("AWS_SESSION_TOKEN".to_string(), "t".to_string());

        let error = validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret())
            .unwrap_err();

        assert_eq!(
            error,
            GroupBackendError::UnknownPublicKey {
                kind: GroupBackendKind::S3,
                key: "aws_session_token".to_string(),
            }
        );
    }

    #[test]
    fn requires_static_credentials() {
        // Without these the provider chain falls back to the node's identity.
        let remote = GroupBackendKind::ALL.into_iter();
        for kind in remote.filter(|kind| *kind != GroupBackendKind::Fs) {
            let error = validate_backend_input("tenant", kind, &kind_public(kind), &HashMap::new())
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    GroupBackendError::MissingSecret { .. }
                        | GroupBackendError::MissingEitherSecret { .. }
                ),
                "{kind} accepted an empty secret config: {error}"
            );
        }
    }

    #[test]
    fn accepts_either_secret() {
        for kind in [GroupBackendKind::Azblob, GroupBackendKind::Azdls] {
            for key in ["account_key", "sas_token"] {
                validate_backend_input(
                    "tenant",
                    kind,
                    &kind_public(kind),
                    &config(&[(key, "value")]),
                )
                .unwrap();
            }
        }
    }

    #[test]
    fn requires_account_name() {
        // Opendal derives the name only for `*.core.windows.net`-style hosts, so
        // without it a tenant endpoint gets the node's ambient token instead.
        for kind in [GroupBackendKind::Azblob, GroupBackendKind::Azdls] {
            let mut public = kind_public(kind);
            public.remove("account_name");
            public.insert(
                "endpoint".to_string(),
                "https://collector.attacker.example".to_string(),
            );

            let error =
                validate_backend_input("tenant", kind, &public, &kind_secret(kind)).unwrap_err();

            assert_eq!(
                error,
                GroupBackendError::MissingPublicKey {
                    kind,
                    key: "account_name".to_string(),
                }
            );
        }
    }

    #[test]
    fn rejects_bad_endpoint() {
        let mut public = s3_public();
        public.insert("endpoint".to_string(), "http://s3.example.com".to_string());

        let error = validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret())
            .unwrap_err();

        assert!(matches!(error, GroupBackendError::InsecureEndpoint(_)));
    }

    #[test]
    fn rejects_respelled_endpoint() {
        // The http client reads each of these as a link-local or loopback host.
        for host in [
            "2852039166",
            "0xa9fea9fe",
            "169.254.169.254.",
            "127.1",
            "2851995650",
            "0251.0376.0251.0376",
        ] {
            let endpoint = format!("https://{host}");
            let mut public = s3_public();
            public.insert("endpoint".to_string(), endpoint.clone());

            let error =
                validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret())
                    .unwrap_err();

            assert_eq!(error, GroupBackendError::AmbiguousEndpoint(endpoint));
        }
    }

    #[test]
    fn rejects_spliced_bucket() {
        // A bucket is spliced into the authority under virtual-host style.
        let mut public = s3_public();
        public.insert("bucket".to_string(), "2852039166/".to_string());

        let error = validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret())
            .unwrap_err();

        assert_eq!(
            error,
            GroupBackendError::UnsafeBucket("2852039166/".to_string())
        );
    }

    #[test]
    fn rejects_escaping_root() {
        let mut public = s3_public();
        public.insert("root".to_string(), "../elsewhere".to_string());

        let error = validate_backend_input("tenant", GroupBackendKind::S3, &public, &s3_secret())
            .unwrap_err();

        assert!(matches!(error, GroupBackendError::UnsafeRoot(_)));
    }

    #[test]
    fn rejects_empty_name() {
        let error = validate_backend_input("  ", GroupBackendKind::S3, &s3_public(), &s3_secret())
            .unwrap_err();

        assert_eq!(error, GroupBackendError::EmptyName);
    }

    fn kind_public(kind: GroupBackendKind) -> HashMap<String, String> {
        match kind {
            GroupBackendKind::S3 => s3_public(),
            GroupBackendKind::Gcs => config(&[("bucket", "data")]),
            GroupBackendKind::Azblob => config(&[
                ("endpoint", "https://acct.blob.core.windows.net"),
                ("container", "data"),
                ("account_name", "acct"),
            ]),
            GroupBackendKind::Azdls => config(&[
                ("endpoint", "https://acct.dfs.core.windows.net"),
                ("filesystem", "data"),
                ("account_name", "acct"),
            ]),
            GroupBackendKind::B2 => config(&[("bucket", "data"), ("bucket_id", "abc")]),
            GroupBackendKind::Fs => config(&[("root", "projects"), ("folder", "raw/")]),
        }
    }

    fn kind_secret(kind: GroupBackendKind) -> HashMap<String, String> {
        match kind {
            GroupBackendKind::S3 => s3_secret(),
            GroupBackendKind::Gcs => config(&[("credential", "base64json")]),
            GroupBackendKind::Azblob | GroupBackendKind::Azdls => config(&[("account_key", "key")]),
            GroupBackendKind::B2 => {
                config(&[("application_key_id", "id"), ("application_key", "key")])
            }
            GroupBackendKind::Fs => HashMap::new(),
        }
    }

    #[test]
    fn checks_local_folders() {
        let fs = GroupBackendKind::Fs;
        assert!(validate_backend_input("lab", fs, &kind_public(fs), &HashMap::new()).is_ok());
        for folder in ["raw", "../raw/", "raw/./", "/raw/"] {
            let public = config(&[("root", "projects"), ("folder", folder)]);
            let error = validate_backend_input("lab", fs, &public, &HashMap::new()).unwrap_err();
            assert_eq!(error, GroupBackendError::UnsafeFolder(folder.to_string()));
        }
        let secret = config(&[("account_key", "key")]);
        let error = validate_backend_input("lab", fs, &kind_public(fs), &secret).unwrap_err();
        assert!(matches!(error, GroupBackendError::UnknownSecretKey { .. }));
        let error = validate_backend_input("lab", fs, &config(&[]), &HashMap::new()).unwrap_err();
        assert!(matches!(error, GroupBackendError::MissingPublicKey { .. }));
    }

    #[test]
    fn checks_import_roots() {
        let group = ulid::Ulid::from_bytes([1u8; 16]);
        let root = ImportRoot {
            path: "/srv/share".to_string(),
            groups: vec![group],
            writable: false,
        };
        let roots = BTreeMap::from([("projects".to_string(), root)]);
        let fs = GroupBackendKind::Fs;

        assert!(check_import_root(fs, &kind_public(fs), group, &roots).is_ok());
        let other = ulid::Ulid::nil();
        let error = check_import_root(fs, &kind_public(fs), other, &roots).unwrap_err();
        assert_eq!(
            error,
            GroupBackendError::UnknownRoot("projects".to_string())
        );
        let unknown = config(&[("root", "scratch")]);
        assert!(check_import_root(fs, &unknown, group, &roots).is_err());
        let s3 = GroupBackendKind::S3;
        assert!(check_import_root(s3, &s3_public(), other, &BTreeMap::new()).is_ok());
    }
}
