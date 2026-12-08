//! Tests parsing of the backends file and the rejection of invalid defaults, rules and quotas.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::BackendsFile;
use crate::structs::storage::blob::{BackendRef, BlobTimeoutConfig};
use crate::structs::storage::cleanup::CleanupStrategy;
use crate::structs::storage::routing::RoutingTarget;

const FILE: &str = r#"
[backend.default]
type = "filesystem"
root = "/data/blob"
multipart_bucket = "uploaded-parts"
default = true

[backend.cold]
type = "s3"
class = "cold"
allow_tenants = false
quota_bytes = 10995116277760
root = ""
endpoint = "https://s3.example.org"
region = "eu-central-1"
bucket_prefix = "aruna-cold-"
max_bucket_size = 100000
multipart_bucket = "cold-parts"
force_path_style = true

[[routing]]
bucket = "raw-archive"
target = { class = "cold" }

[[routing]]
key_prefix = "archive/"
target = { backend = "cold" }

[egress]
serve_group_backends = false
deny = ["203.0.113.0/24"]
"#;

fn secrets(_: &str) -> Option<(String, String)> {
    Some(("key".to_string(), "secret".to_string()))
}

#[test]
fn resolves_full_file() {
    let parsed = BackendsFile::parse(FILE).unwrap();

    let config = parsed
        .resolve(&secrets, BlobTimeoutConfig::default())
        .unwrap();

    assert_eq!(config.default_name, "default");
    assert_eq!(config.backends.len(), 2);
    let cold = config
        .backends
        .iter()
        .find(|entry| entry.name == "cold")
        .unwrap();
    assert_eq!(cold.class.as_deref(), Some("cold"));
    assert!(!cold.allow_tenants);
    assert_eq!(cold.quota_bytes, Some(10_995_116_277_760));
    assert!(
        config
            .backends
            .iter()
            .find(|entry| entry.name == "default")
            .is_some_and(|entry| entry.allow_tenants && entry.quota_bytes.is_none())
    );
    assert_eq!(
        cold.config
            .service_config
            .get("access_key_id")
            .map(String::as_str),
        Some("key")
    );
    assert_eq!(config.rules.len(), 2);
    assert_eq!(
        config.rules[0].target,
        RoutingTarget::Class("cold".to_string())
    );
    assert_eq!(
        config.rules[1].target,
        RoutingTarget::Backend(BackendRef::Node("cold".to_string()))
    );
    assert!(!config.serve_group_backends);
    assert_eq!(config.extra_deny.len(), 1);
}

#[test]
fn rejects_two_defaults() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
default = true
[backend.b]
type = "filesystem"
default = true
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&secrets, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_no_default() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&secrets, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_duplicate_class() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
class = "cold"
default = true
[backend.b]
type = "filesystem"
class = "cold"
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&secrets, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_unknown_target() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
default = true

[[routing]]
target = { class = "glacier" }
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&secrets, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_tied_rules() {
    // Both rules match the same write with the same specificity, so file
    // order would silently decide where the bytes land.
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
root = "/data/blob"
multipart_bucket = "parts"
default = true

[[routing]]
bucket = "raw"
target = { backend = "a" }

[[routing]]
group = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
target = { backend = "a" }
"#,
    )
    .unwrap();

    let error = file
        .resolve(&secrets, BlobTimeoutConfig::default())
        .unwrap_err()
        .to_string();

    assert!(error.contains("bucket=raw"), "{error}");
    assert!(
        error.contains("group=01ARZ3NDEKTSV4RRFFQ69G5FAV"),
        "{error}"
    );
}

#[test]
fn rejects_missing_secrets() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "s3"
endpoint = "https://s3.example.org"
multipart_bucket = "parts"
default = true
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&|_| None, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_zero_quota() {
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
default = true
quota_bytes = 0
"#,
    )
    .unwrap();

    assert!(
        file.resolve(&secrets, BlobTimeoutConfig::default())
            .is_err()
    );
}

#[test]
fn rejects_missing_multipart() {
    // Regular writes would work and every UploadPart would fail.
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
default = true
"#,
    )
    .unwrap();

    let error = file
        .resolve(&secrets, BlobTimeoutConfig::default())
        .unwrap_err()
        .to_string();

    assert!(error.contains("multipart_bucket"), "{error}");
}

#[test]
fn rejects_blank_root() {
    // Without a root the node would serve blobs from the filesystem root.
    for root in ["", "root = \"   \""] {
        let file = BackendsFile::parse(&format!(
            r#"
[backend.a]
type = "filesystem"
{root}
multipart_bucket = "parts"
default = true
"#
        ))
        .unwrap();

        let error = file
            .resolve(&secrets, BlobTimeoutConfig::default())
            .unwrap_err()
            .to_string();

        assert!(error.contains("root"), "{error}");
    }
}

#[test]
fn resolves_cleanup_modes() {
    // Node backends reclaim unless the operator says otherwise.
    let file = BackendsFile::parse(
        r#"
[backend.a]
type = "filesystem"
root = "/data"
multipart_bucket = "parts"
default = true

[backend.tape]
type = "filesystem"
root = "/tape"
multipart_bucket = "tape-parts"
cleanup = "retain"

[backend.warm]
type = "filesystem"
root = "/warm"
multipart_bucket = "warm-parts"
cleanup = "reclaim"
reclaim_after_secs = 60
"#,
    )
    .unwrap();

    let config = file
        .resolve(&secrets, BlobTimeoutConfig::default())
        .unwrap();
    let strategy = |name: &str| {
        config
            .backends
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.cleanup)
            .unwrap()
    };

    assert_eq!(strategy("a"), CleanupStrategy::node_default());
    assert_eq!(strategy("tape"), CleanupStrategy::Retain);
    assert_eq!(
        strategy("warm"),
        CleanupStrategy::Reclaim {
            after: std::time::Duration::from_secs(60)
        }
    );
}

#[test]
fn rejects_bad_cleanup() {
    for entry in [
        "cleanup = \"purge\"",
        "cleanup = \"retain\"\nreclaim_after_secs = 60",
        "reclaim_after_secs = 0",
    ] {
        let file = BackendsFile::parse(&format!(
            r#"
[backend.a]
type = "filesystem"
root = "/data"
multipart_bucket = "parts"
default = true
{entry}
"#
        ))
        .unwrap();

        assert!(
            file.resolve(&secrets, BlobTimeoutConfig::default())
                .is_err(),
            "{entry}"
        );
    }
}

fn with_roots(roots: &str) -> Result<super::NodeBackendsConfig, crate::errors::ConversionError> {
    let file = format!("{FILE}\n{roots}");
    BackendsFile::parse(&file)?.resolve(&secrets, BlobTimeoutConfig::default())
}

#[test]
fn resolves_import_roots() {
    let path = std::env::temp_dir();
    let path = path.to_str().unwrap();
    let group = "01JC0000000000000000000000";
    let config = with_roots(&format!(
        "[import_root.projects]\npath = '{path}'\ngroups = [\"{group}\"]\n\n\
             [import_root.scratch]\npath = '{path}'\ngroups = [\"{group}\"]\nwritable = true\n"
    ))
    .unwrap();

    let projects = &config.import_roots["projects"];
    assert_eq!(projects.path, path);
    assert!(projects.allows(group.parse().unwrap()));
    assert!(!projects.allows(ulid::Ulid::nil()));
    assert!(!projects.writable);
    assert!(config.import_roots["scratch"].writable);
}

#[test]
fn rejects_bad_roots() {
    let path = std::env::temp_dir();
    let path = path.to_str().unwrap();
    let group = "01JC0000000000000000000000";
    for roots in [
        format!("[import_root.a]\npath = 'relative/folder'\ngroups = [\"{group}\"]\n"),
        format!("[import_root.a]\npath = '{path}'\ngroups = []\n"),
        format!("[import_root.a]\npath = '{path}'\n"),
        format!("[import_root.a]\ngroups = [\"{group}\"]\n"),
        format!("[import_root.a]\npath = '{path}'\ngroups = [\"not-a-group\"]\n"),
        format!("[import_root.a]\npath = '{path}'\ngroups = [\"{group}\"]\nmode = \"rw\"\n"),
    ] {
        assert!(with_roots(&roots).is_err(), "{roots}");
    }
}

#[test]
fn rejects_unknown_keys() {
    assert!(
        BackendsFile::parse(
            r#"
[backend.a]
type = "filesystem"
secret_access_key = "leaked"
"#
        )
        .is_err()
    );
}
