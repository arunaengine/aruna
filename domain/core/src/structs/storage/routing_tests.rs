//! Tests routing rule precedence, tie rejection and storage class fallback.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BackendCatalog, NodeRoutingRule, RoutingError, RoutingSnapshot, RoutingTarget,
    StorageRoutingRule, resolve_backend, target_warnings, validate_rule_set,
    validate_storage_class, validate_tenant_rules, validate_tenant_target,
};
use crate::structs::storage::backend_import::{BackendImport, PLAIN_PATTERN};
use crate::structs::storage::blob::{BackendRef, ResolvedBackend};
use crate::structs::storage::overflow::{BucketLimits, BucketOverflow};
use std::collections::BTreeSet;
use ulid::Ulid;

fn catalog() -> BackendCatalog {
    BackendCatalog::new("default")
        .with_backend("default", None)
        .with_backend("cold", Some("cold".to_string()))
        .with_backend("tape", Some("archive".to_string()))
}

fn snapshot() -> RoutingSnapshot {
    RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog())
}

fn rule(prefix: &str, exact: bool, backend: &str) -> StorageRoutingRule {
    StorageRoutingRule {
        key_prefix: prefix.to_string(),
        exact,
        target: RoutingTarget::Backend(BackendRef::Node(backend.to_string())),
    }
}

fn class_rule(prefix: &str, class: &str) -> StorageRoutingRule {
    StorageRoutingRule {
        key_prefix: prefix.to_string(),
        exact: false,
        target: RoutingTarget::Class(class.to_string()),
    }
}

fn node(backend: &str) -> ResolvedBackend {
    ResolvedBackend::new(
        BackendRef::Node(backend.to_string()),
        catalog().class_of(backend).map(str::to_string),
    )
}

#[test]
fn uses_node_default() {
    assert_eq!(
        resolve_backend(&snapshot(), "b", "k").unwrap(),
        node("default")
    );
}

#[test]
fn exact_beats_prefix() {
    let snapshot = snapshot().with_bucket_rules(vec![
        rule("archive/", false, "cold"),
        rule("archive/one", true, "tape"),
    ]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "archive/one").unwrap(),
        node("tape")
    );
    assert_eq!(
        resolve_backend(&snapshot, "b", "archive/two").unwrap(),
        node("cold")
    );
}

#[test]
fn exact_needs_key() {
    let snapshot = snapshot().with_bucket_rules(vec![rule("archive/", true, "tape")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "archive/one").unwrap(),
        node("default")
    );
    assert_eq!(
        resolve_backend(&snapshot, "b", "archive/").unwrap(),
        node("tape")
    );
}

#[test]
fn longest_prefix_wins() {
    let snapshot = snapshot().with_bucket_rules(vec![
        rule("", false, "default"),
        rule("a/", false, "cold"),
        rule("a/b/", false, "tape"),
    ]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "a/b/x").unwrap(),
        node("tape")
    );
    assert_eq!(
        resolve_backend(&snapshot, "b", "a/x").unwrap(),
        node("cold")
    );
    assert_eq!(
        resolve_backend(&snapshot, "b", "z").unwrap(),
        node("default")
    );
}

#[test]
fn bucket_beats_group() {
    let snapshot = snapshot()
        .with_bucket_rules(vec![rule("", false, "cold")])
        .with_group_default(Some(RoutingTarget::Backend(BackendRef::Node(
            "tape".to_string(),
        ))));

    assert_eq!(resolve_backend(&snapshot, "b", "k").unwrap(), node("cold"));
}

#[test]
fn group_beats_node() {
    let snapshot = snapshot()
        .with_group_default(Some(RoutingTarget::Class("cold".to_string())))
        .with_node_rules(vec![NodeRoutingRule {
            group: None,
            bucket: None,
            key_prefix: None,
            target: RoutingTarget::Backend(BackendRef::Node("tape".to_string())),
        }]);

    assert_eq!(resolve_backend(&snapshot, "b", "k").unwrap(), node("cold"));
}

fn node_rule(group: Option<Ulid>, bucket: Option<&str>, prefix: Option<&str>) -> NodeRoutingRule {
    NodeRoutingRule {
        group,
        bucket: bucket.map(str::to_string),
        key_prefix: prefix.map(str::to_string),
        target: RoutingTarget::Backend(BackendRef::Node("cold".to_string())),
    }
}

#[test]
fn rejects_tied_rules() {
    // A group-only and a bucket-only rule both score (1, 0) and both match
    // one write, so file order would decide it.
    let rules = vec![
        node_rule(Some(Ulid::from_bytes([1u8; 16])), None, None),
        node_rule(None, Some("raw"), None),
    ];

    assert!(matches!(
        super::validate_node_rules(&rules),
        Err(RoutingError::AmbiguousRules { .. })
    ));
}

#[test]
fn allows_disjoint_rules() {
    // Equal scores are fine when no single write can match both.
    let rules = vec![
        node_rule(Some(Ulid::from_bytes([1u8; 16])), None, None),
        node_rule(Some(Ulid::from_bytes([2u8; 16])), None, None),
        node_rule(None, None, Some("a/")),
        node_rule(None, None, Some("b/")),
    ];

    assert!(super::validate_node_rules(&rules).is_ok());
}

#[test]
fn ranks_node_rules() {
    // More set fields wins; equal fields fall back to the longer prefix.
    let group = Ulid::from_bytes([1u8; 16]);
    let snapshot = snapshot().with_node_rules(vec![
        NodeRoutingRule {
            group: None,
            bucket: None,
            key_prefix: Some("a/".to_string()),
            target: RoutingTarget::Backend(BackendRef::Node("default".to_string())),
        },
        NodeRoutingRule {
            group: None,
            bucket: None,
            key_prefix: Some("a/b/".to_string()),
            target: RoutingTarget::Backend(BackendRef::Node("cold".to_string())),
        },
        NodeRoutingRule {
            group: Some(group),
            bucket: Some("b".to_string()),
            key_prefix: None,
            target: RoutingTarget::Backend(BackendRef::Node("tape".to_string())),
        },
    ]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "a/b/x").unwrap(),
        node("tape")
    );
    assert_eq!(
        resolve_backend(&snapshot, "other", "a/b/x").unwrap(),
        node("cold")
    );
    assert_eq!(
        resolve_backend(&snapshot, "other", "a/x").unwrap(),
        node("default")
    );
}

#[test]
fn filters_node_scope() {
    let snapshot = snapshot().with_node_rules(vec![NodeRoutingRule {
        group: Some(Ulid::from_bytes([2u8; 16])),
        bucket: None,
        key_prefix: None,
        target: RoutingTarget::Backend(BackendRef::Node("cold".to_string())),
    }]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k").unwrap(),
        node("default")
    );
}

#[test]
fn class_target_resolves() {
    let snapshot = snapshot().with_bucket_rules(vec![StorageRoutingRule {
        key_prefix: String::new(),
        exact: false,
        target: RoutingTarget::Class("archive".to_string()),
    }]);

    assert_eq!(resolve_backend(&snapshot, "b", "k").unwrap(), node("tape"));
}

#[test]
fn class_miss_continues() {
    // A class this node does not offer is a miss, not a failure.
    let snapshot = snapshot().with_bucket_rules(vec![class_rule("", "glacier")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k").unwrap(),
        node("default")
    );
}

#[test]
fn miss_tries_next() {
    // The miss skips one rung only; the next-most-specific rule decides.
    let snapshot = snapshot().with_bucket_rules(vec![
        StorageRoutingRule {
            key_prefix: "a/one".to_string(),
            exact: true,
            target: RoutingTarget::Class("glacier".to_string()),
        },
        class_rule("a/", "cold"),
        rule("", false, "tape"),
    ]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "a/one").unwrap(),
        node("cold")
    );
}

#[test]
fn miss_reaches_node() {
    let snapshot = snapshot()
        .with_group_default(Some(RoutingTarget::Class("glacier".to_string())))
        .with_node_rules(vec![NodeRoutingRule {
            group: None,
            bucket: None,
            key_prefix: None,
            target: RoutingTarget::Backend(BackendRef::Node("tape".to_string())),
        }]);

    assert_eq!(resolve_backend(&snapshot, "b", "k").unwrap(), node("tape"));
}

#[test]
fn reserved_skips_tenants() {
    // `allow_tenants = false` hides the class from tenant rules only.
    let catalog = BackendCatalog::new("default")
        .with_backend("default", None)
        .with_reserved("tape", Some("archive".to_string()));
    let snapshot = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog)
        .with_bucket_rules(vec![class_rule("", "archive")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k").unwrap(),
        ResolvedBackend::new(BackendRef::Node("default".to_string()), None)
    );

    let operator = snapshot.clone().with_node_rules(vec![NodeRoutingRule {
        group: None,
        bucket: None,
        key_prefix: None,
        target: RoutingTarget::Class("archive".to_string()),
    }]);

    assert_eq!(
        resolve_backend(&operator, "b", "k").unwrap(),
        ResolvedBackend::new(
            BackendRef::Node("tape".to_string()),
            Some("archive".to_string())
        )
    );
}

#[test]
fn rejects_full_backend() {
    // A rule that names a full backend fails rather than writing elsewhere.
    let catalog = catalog().with_quota("cold", Some(10)).mark_full("cold");
    let snapshot = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog)
        .with_bucket_rules(vec![rule("", false, "cold")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::BackendFull(BackendRef::Node(
            "cold".to_string()
        )))
    );
}

#[test]
fn class_skips_full() {
    // A class preference treats a full backend as a class this node lacks.
    let catalog = catalog().mark_full("cold");
    let snapshot = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog)
        .with_bucket_rules(vec![class_rule("", "cold")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k").unwrap(),
        node("default")
    );
}

#[test]
fn default_full_fails() {
    // The terminal landing has nowhere to fall through to.
    let catalog = catalog().mark_full("default");
    let snapshot = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::BackendFull(BackendRef::Node(
            "default".to_string()
        )))
    );
}

#[test]
fn quotas_list_capped() {
    let catalog = catalog().with_quota("cold", Some(10));

    assert_eq!(catalog.quotas(), vec![("cold".to_string(), 10)]);
}

#[test]
fn capacity_needs_quotas() {
    // One uncapped backend leaves the node's capacity unknown.
    let partly = catalog().with_quota("cold", Some(10));
    assert_eq!(partly.capacity(), None);
    let capped = partly
        .with_quota("default", Some(5))
        .with_quota("tape", Some(1));
    assert_eq!(capped.capacity(), Some(16));
}

#[test]
fn retired_takes_nothing() {
    // A retired backend has no quota, yet it neither hides the capacity nor takes a write.
    let catalog = BackendCatalog::new("local")
        .with_backend("local", None)
        .with_quota("local", Some(5))
        .with_retired("default");
    assert_eq!(catalog.capacity(), Some(5));
    assert_eq!(catalog.cleanup_of("default"), None);
    let named = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), catalog)
        .with_bucket_rules(vec![rule("a/", false, "default")]);
    let default = BackendRef::node_default();
    assert_eq!(
        resolve_backend(&named, "b", "a/k"),
        Err(RoutingError::UnknownBackend(default))
    );
    let other = resolve_backend(&named, "b", "k").unwrap();
    assert_eq!(other.backend, BackendRef::Node("local".to_string()));
}

#[test]
fn unknown_backend_fails() {
    let snapshot = snapshot().with_bucket_rules(vec![rule("", false, "ghost")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::UnknownBackend(BackendRef::Node(
            "ghost".to_string()
        )))
    );
}

#[test]
fn binding_failure_aborts() {
    // A broken named backend wins over any less specific rule that works.
    let snapshot =
        snapshot().with_bucket_rules(vec![rule("a/one", true, "ghost"), class_rule("a/", "cold")]);

    assert_eq!(
        resolve_backend(&snapshot, "b", "a/one"),
        Err(RoutingError::UnknownBackend(BackendRef::Node(
            "ghost".to_string()
        )))
    );
}

#[test]
fn missing_default_fails() {
    let snapshot = RoutingSnapshot::new(Ulid::from_bytes([1u8; 16]), BackendCatalog::new("gone"));

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::UnknownBackend(BackendRef::Node(
            "gone".to_string()
        )))
    );
}

#[test]
fn group_target_resolves() {
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let snapshot = RoutingSnapshot::new(
        Ulid::from_bytes([1u8; 16]),
        catalog().with_group(backend_id),
    )
    .with_group_default(Some(RoutingTarget::Backend(BackendRef::Group(backend_id))));

    assert_eq!(
        resolve_backend(&snapshot, "b", "k").unwrap(),
        ResolvedBackend::new(BackendRef::Group(backend_id), None)
    );
}

#[test]
fn unknown_group_fails() {
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let snapshot =
        snapshot().with_group_default(Some(RoutingTarget::Backend(BackendRef::Group(backend_id))));

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::UnknownBackend(BackendRef::Group(backend_id)))
    );
}

#[test]
fn group_egress_disabled() {
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let snapshot = RoutingSnapshot::new(
        Ulid::from_bytes([1u8; 16]),
        catalog().with_group(backend_id).without_group_egress(),
    )
    .with_group_default(Some(RoutingTarget::Backend(BackendRef::Group(backend_id))));

    assert_eq!(
        resolve_backend(&snapshot, "b", "k"),
        Err(RoutingError::GroupEgressDisabled)
    );
}

#[test]
fn rejects_duplicate_rules() {
    assert_eq!(
        validate_rule_set(&[rule("a/", false, "cold"), rule("a/", false, "tape")]),
        Err(RoutingError::DuplicateRule("a/".to_string()))
    );
    validate_rule_set(&[rule("a/", false, "cold"), rule("a/", true, "tape")]).unwrap();
}

#[test]
fn validates_class_names() {
    for ok in ["hot", "cold-2", "a", &"x".repeat(32)] {
        validate_storage_class(ok).unwrap();
    }
    for bad in ["", "Hot", "co ld", "cold_2", &"x".repeat(33)] {
        assert_eq!(
            validate_storage_class(bad),
            Err(RoutingError::InvalidClass(bad.to_string()))
        );
    }
}

#[test]
fn rejects_operator_target() {
    // Tenant records must never bind an operator backend name.
    let owned = BTreeSet::from([Ulid::from_bytes([5u8; 16])]);
    assert_eq!(
        validate_tenant_rules(&[rule("a/", false, "cold")], &owned),
        Err(RoutingError::OperatorBackendTarget)
    );
    validate_tenant_rules(&[class_rule("a/", "cold")], &owned).unwrap();
    validate_tenant_target(
        &RoutingTarget::Backend(BackendRef::Group(Ulid::from_bytes([5u8; 16]))),
        &owned,
    )
    .unwrap();
    assert_eq!(
        validate_tenant_rules(&[class_rule("a/", "COLD")], &owned),
        Err(RoutingError::InvalidClass("COLD".to_string()))
    );
}

#[test]
fn rejects_foreign_backend() {
    // A rule naming another group's backend would route bytes to its
    // endpoint and credentials, so the id has to be one this group owns.
    let foreign = Ulid::from_bytes([7u8; 16]);
    let owned = BTreeSet::from([Ulid::from_bytes([5u8; 16])]);
    let target = RoutingTarget::Backend(BackendRef::Group(foreign));

    assert_eq!(
        validate_tenant_target(&target, &owned),
        Err(RoutingError::ForeignBackend(foreign))
    );
    assert_eq!(
        validate_tenant_target(&target, &BTreeSet::new()),
        Err(RoutingError::ForeignBackend(foreign))
    );
}

#[test]
fn warns_unserved_target() {
    let catalog = catalog().with_reserved("tape", Some("archive".to_string()));
    let targets = [
        RoutingTarget::Class("cold".to_string()),
        RoutingTarget::Class("archive".to_string()),
        RoutingTarget::Class("glacier".to_string()),
        RoutingTarget::Backend(BackendRef::Group(Ulid::from_bytes([5u8; 16]))),
    ];

    let warnings = target_warnings(&catalog, targets.iter());

    assert_eq!(warnings.len(), 3);
    assert!(warnings[0].contains("archive"));
    assert!(warnings[1].contains("glacier"));
    assert!(warnings[2].contains("not registered"));
}

#[test]
fn key_bytes_differ() {
    let id = Ulid::from_bytes([5u8; 16]);
    assert_eq!(
        BackendRef::node_default().key_bytes(),
        b"n:default".to_vec()
    );
    assert_eq!(
        BackendRef::Group(id).key_bytes(),
        format!("g:{id}").into_bytes()
    );
    assert_ne!(
        BackendRef::Node(id.to_string()).key_bytes(),
        BackendRef::Group(id).key_bytes()
    );
}

#[test]
fn finds_plain_targets() {
    use crate::structs::storage::backend_import::DEFAULT_PATTERN;
    use crate::structs::storage::format::Compression;
    let (source, target) = (Ulid::from_bytes([2u8; 16]), Ulid::from_bytes([3u8; 16]));
    let rule = BackendImport {
        import_id: Ulid::nil(),
        group_id: Ulid::nil(),
        backend_id: source,
        backend_prefix: "raw/".to_string(),
        bucket: "b".to_string(),
        key_prefix: "in/".to_string(),
        schedule: None,
        created_by: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: DEFAULT_PATTERN.to_string(),
    };
    let id = Ulid::from_parts(1, 1);
    let mut snapshot = snapshot();
    snapshot.imports = vec![rule.clone()];
    let found = snapshot.plain_target("b", "in/a.csv", id).unwrap();
    assert_eq!(found.path, format!("raw/a.csv~{id}"));
    assert_eq!(found.backend, BackendRef::Group(source));
    assert!(found.listed && !found.same_name && !found.mapped);
    // A mapped key writes at its storage path, which only a record proves its own.
    let mut mapped = snapshot.clone();
    let rules = vec![crate::structs::storage::discovery::DiscoveryRule {
        pattern: "lars/{name}".to_string(),
        folder: "foobar/".to_string(),
    }];
    mapped.mappings.insert(rule.import_id, rules);
    let found = mapped.plain_target("b", "in/foobar/sub/a.csv", id).unwrap();
    assert_eq!(found.path, format!("raw/lars/sub/a.csv~{id}"));
    assert!(found.mapped);
    assert_eq!(snapshot.plain_target("b", "out/a.csv", id), None);
    assert_eq!(snapshot.plain_target("other", "in/a.csv", id), None);

    let mut moved = rule;
    moved.write_backend_id = Some(target);
    moved.write_prefix = Some("data/".to_string());
    snapshot.imports = vec![moved];
    assert!(!snapshot.plain_target("b", "in/a.csv", id).unwrap().listed);
    // The write folder may not reach into Aruna's own container on the backend.
    snapshot.containers.insert(target, vec!["data".to_string()]);
    assert_eq!(snapshot.plain_target("b", "in/a.csv", id), None);

    snapshot.containers.clear();
    let compressed = snapshot.with_compression(Compression::Zstd { level: 3 });
    assert_eq!(compressed.plain_target("b", "in/a.csv", id), None);
}

/// Rule `id` linking the whole bucket `b` to the provider bucket `folder`.
fn link(id: u8, folder: &str) -> BackendImport {
    BackendImport {
        import_id: Ulid::from_bytes([id; 16]),
        group_id: Ulid::from_bytes([1u8; 16]),
        backend_id: Ulid::from_bytes([2u8; 16]),
        backend_prefix: folder.to_string(),
        bucket: "b".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: PLAIN_PATTERN.to_string(),
    }
}

const LIMITS: BucketLimits = BucketLimits {
    max_objects: Some(10),
    max_bytes: None,
};

/// Bucket `b` with three provider buckets, of which the one of rule `open` takes new files.
fn overflowed(open: u8) -> RoutingSnapshot {
    let mut snapshot = snapshot();
    snapshot.imports = vec![link(4, "lab/"), link(5, "lab-2/"), link(6, "lab-3/")];
    let overflow = BucketOverflow {
        limits: Some(LIMITS),
        open: Ulid::from_bytes([open; 16]),
        failure: None,
    };
    snapshot.overflows.insert("b".to_string(), overflow);
    snapshot
}

/// The places a write of `key` to bucket `b` may take, in order.
fn paths(snapshot: &RoutingSnapshot, key: &str) -> Vec<String> {
    let targets = snapshot.plain_targets("b", key, Ulid::from_parts(1, 1));
    // The single target is always the first of all targets.
    let single = snapshot.plain_target("b", key, Ulid::from_parts(1, 1));
    assert_eq!(targets.first(), single.as_ref());
    targets.into_iter().map(|target| target.path).collect()
}

#[test]
fn open_rule_first() {
    // A new key goes to the open rule; the other provider buckets follow for an overwrite.
    let snapshot = overflowed(5);
    assert_eq!(snapshot.open_rule("b"), Some(&link(5, "lab-2/")));
    assert_eq!(
        paths(&snapshot, "a.csv"),
        ["lab-2/a.csv", "lab/a.csv", "lab-3/a.csv"]
    );
    let targets = snapshot.plain_targets("b", "a.csv", Ulid::nil());
    assert!(targets.iter().all(|target| target.limits == Some(LIMITS)));
    assert!(targets.iter().all(|target| target.shared.is_empty()));
    // A key without a plain path has no place in any provider bucket.
    assert!(paths(&snapshot, "x//a.csv").is_empty());

    // Without the open rule the newest one takes new files.
    let missing = overflowed(9);
    assert_eq!(missing.open_rule("b"), None);
    assert_eq!(
        paths(&missing, "a.csv"),
        ["lab-3/a.csv", "lab/a.csv", "lab-2/a.csv"]
    );
}

#[test]
fn ended_limits_stay() {
    // Without limits nothing is counted, but new files still go to the open rule.
    let mut snapshot = overflowed(6);
    if let Some(overflow) = snapshot.overflows.get_mut("b") {
        overflow.limits = None;
    }
    let targets = snapshot.plain_targets("b", "a.csv", Ulid::nil());
    assert_eq!(targets.len(), 3);
    assert_eq!(targets[0].path, "lab-3/a.csv");
    assert!(targets.iter().all(|target| target.limits.is_none()));
}

#[test]
fn saved_path_keeps_rule() {
    // An upload that began in an older provider bucket ends under the rule of that bucket.
    let snapshot = overflowed(6);
    let storage = BackendRef::Group(Ulid::from_bytes([2u8; 16]));
    let saved = |path: &str| {
        let target = snapshot.saved_target("b", "a.csv", &storage, path);
        target.map(|target| (target.import_id, target.listed, target.limits))
    };
    for (id, path) in [(4, "lab/a.csv"), (5, "lab-2/a.csv"), (6, "lab-3/a.csv")] {
        let expected = (Ulid::from_bytes([id; 16]), true, Some(LIMITS));
        assert_eq!(saved(path), Some(expected), "{path}");
    }
    // A path in no provider bucket of the bucket falls back to the open rule.
    let open = Ulid::from_bytes([6u8; 16]);
    assert_eq!(saved("old/a.csv"), Some((open, false, Some(LIMITS))));
}

#[test]
fn specific_rule_alone() {
    // A key below the folder of a more specific rule has that one place and no limits.
    let mut snapshot = overflowed(5);
    let mut folder = link(7, "raw/in/");
    folder.key_prefix = "in/".to_string();
    snapshot.imports.push(folder);
    assert_eq!(paths(&snapshot, "in/a.csv"), ["raw/in/a.csv"]);
    let target = snapshot.plain_target("b", "in/a.csv", Ulid::nil()).unwrap();
    assert_eq!(target.limits, None);
    assert_eq!(paths(&snapshot, "a.csv").len(), 3);
}

#[test]
fn single_link_unchanged() {
    // A bucket without an overflow row has one place per key and counts nothing.
    let mut snapshot = snapshot();
    snapshot.imports = vec![link(4, "lab/")];
    let other = BucketOverflow {
        limits: Some(LIMITS),
        open: Ulid::from_bytes([9u8; 16]),
        failure: None,
    };
    snapshot.overflows.insert("other".to_string(), other);
    assert_eq!(snapshot.open_rule("b"), Some(&link(4, "lab/")));
    assert_eq!(snapshot.open_rule("other"), None);
    assert_eq!(paths(&snapshot, "a.csv"), ["lab/a.csv"]);
    let target = snapshot.plain_target("b", "a.csv", Ulid::nil()).unwrap();
    assert_eq!(target.limits, None);
    // Without a row a saved path belongs to the rule that writes the key now.
    let mut folder = link(7, "raw/in/");
    folder.key_prefix = "in/".to_string();
    snapshot.imports.push(folder.clone());
    let storage = BackendRef::Group(folder.backend_id);
    let saved = snapshot.saved_target("b", "in/a.csv", &storage, "lab/in/a.csv");
    assert_eq!(saved.map(|target| target.import_id), Some(folder.import_id));
}
