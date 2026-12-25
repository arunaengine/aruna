//! Tests what a new share link may name and how a visit is narrowed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::permission_path::permission_pattern_matches;
use aruna_core::structs::storage::blob::object_permission_path;
use aruna_core::user::id::UserId;
use ulid::Ulid;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[2; 32]).public()
}

fn link(target: ShareTarget, mode: ShareMode) -> ShareLink {
    ShareLink {
        id: Ulid::from_bytes([3; 16]),
        group_id: Ulid::from_bytes([4; 16]),
        target,
        mode,
        created_by: UserId::new(Ulid::from_bytes([5; 16]), realm()),
        created_at: 100,
        label: String::new(),
        expires_at: Some(1_000),
        password: None,
        secret: [6; 32],
        signing_key: [6; 32],
        revoked_at: None,
    }
}

fn folder(prefix: &str) -> ShareTarget {
    ShareTarget::Folder {
        bucket: "data".into(),
        prefix: prefix.into(),
    }
}

#[test]
fn uploads_need_folder() {
    let object = ShareTarget::Object {
        bucket: "data".into(),
        key: "a.txt".into(),
    };
    let upload = link(object.clone(), ShareMode::Upload);
    assert_eq!(
        validate_link(&upload, 100),
        Err(ShareRuleError::UploadTarget)
    );
    assert_eq!(validate_link(&link(object, ShareMode::Read), 100), Ok(()));
    let dataset = ShareTarget::Dataset {
        document_id: Ulid::from_bytes([7; 16]),
        places: None,
        contents: Vec::new(),
    };
    let upload = link(dataset, ShareMode::ReadUpload);
    assert_eq!(
        validate_link(&upload, 100),
        Err(ShareRuleError::UploadTarget)
    );
    assert_eq!(
        validate_link(&link(folder("in/"), ShareMode::Upload), 100),
        Ok(())
    );
}

#[test]
fn rejects_bad_links() {
    let read = |target| link(target, ShareMode::Read);
    assert_eq!(
        validate_link(&read(folder("in")), 100),
        Err(ShareRuleError::Prefix)
    );
    assert_eq!(
        validate_link(&read(folder("../in/")), 100),
        Err(ShareRuleError::Prefix)
    );
    assert_eq!(
        validate_link(&read(folder("in/")), 1_000),
        Err(ShareRuleError::Expiry)
    );
    let mut long = read(folder("in/"));
    long.label = "x".repeat(MAX_LABEL + 1);
    assert_eq!(validate_link(&long, 100), Err(ShareRuleError::Label));
}

#[test]
fn scope_confines_visit() {
    let share = link(folder("in [1]/"), ShareMode::Read);
    let pattern = scope_pattern(&share, realm(), NodeScope::Node(node())).unwrap();
    let path = |key: &str| object_permission_path(realm(), share.group_id, node(), "data", key);
    assert!(permission_pattern_matches(&pattern, &path("in [1]/a.txt")));
    assert!(!permission_pattern_matches(&pattern, &path("in 1/a.txt")));
    assert!(!permission_pattern_matches(&pattern, &path("other/a.txt")));
    let context = visit_context(&share, realm(), pattern);
    assert_eq!(context.user_id, share.created_by);
    assert_eq!(context.session.unwrap().kind, SessionKind::Share);
    let upload = link(folder("in/"), ShareMode::Upload);
    let restriction = &visit_context(&upload, realm(), String::new())
        .path_restrictions
        .unwrap()[0];
    assert_eq!(restriction.permission, Permission::WRITE);
}

#[test]
fn members_share_scope() {
    // Every member checks the visit on its own node path, and nothing outside the target.
    let share = link(folder("in [1]/"), ShareMode::Read);
    let pattern = scope_pattern(&share, realm(), NodeScope::Members).unwrap();
    let other = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let path = |node, group, bucket: &str, key: &str| {
        object_permission_path(realm(), group, node, bucket, key)
    };
    for member in [node(), other] {
        assert!(permission_pattern_matches(
            &pattern,
            &path(member, share.group_id, "data", "in [1]/a")
        ));
    }
    assert!(!permission_pattern_matches(
        &pattern,
        &path(other, share.group_id, "data", "in 1/a")
    ));
    assert!(!permission_pattern_matches(
        &pattern,
        &path(other, share.group_id, "other", "in [1]/a")
    ));
    let group = Ulid::from_bytes([8; 16]);
    assert!(!permission_pattern_matches(
        &pattern,
        &path(other, group, "data", "in [1]/a")
    ));
    let object = ShareTarget::Object {
        bucket: "data".into(),
        key: "in/a.txt".into(),
    };
    let pattern = scope_pattern(&link(object, ShareMode::Read), realm(), NodeScope::Members);
    let pattern = pattern.unwrap();
    assert!(permission_pattern_matches(
        &pattern,
        &path(other, share.group_id, "data", "in/a.txt")
    ));
    assert!(!permission_pattern_matches(
        &pattern,
        &path(other, share.group_id, "data", "in/b.txt")
    ));
}

#[test]
fn visit_follows_link() {
    let mut share = link(folder("in/"), ShareMode::Read);
    assert_eq!(visit_expiry(&share, 500), 1_000);
    share.expires_at = None;
    assert_eq!(visit_expiry(&share, 500), 500 + VISIT_SECS);
}

#[test]
fn upload_names_checked() {
    let target = folder("in/");
    assert_eq!(upload_key(&target, "a/b.txt").unwrap(), "in/a/b.txt");
    assert_eq!(upload_key(&target, "../b.txt"), Err(ShareRuleError::Key));
    assert_eq!(upload_key(&target, "/b.txt"), Err(ShareRuleError::Key));
    assert_eq!(upload_key(&target, "a\nb"), Err(ShareRuleError::Key));
    let bucket = ShareTarget::Bucket {
        bucket: "data".into(),
    };
    assert_eq!(upload_key(&bucket, "b.txt").unwrap(), "b.txt");
}

#[test]
fn numbering_keeps_extension() {
    assert_eq!(numbered_key("in/report.pdf", 2), "in/report (2).pdf");
    assert_eq!(numbered_key("report", 1), "report (1)");
    assert_eq!(numbered_key(".env", 1), ".env (1)");
    assert_eq!(numbered_key("in/a.tar.gz", 3), "in/a.tar (3).gz");
}

// Only the scripts of runs at the root of a whole shared bucket are hidden: paths that merely look
// alike are the users' own, and a link into the folder shows it.
#[test]
fn only_scripts_hidden() {
    let bucket = "shared".to_string();
    let whole = ShareTarget::Bucket {
        bucket: bucket.clone(),
    };
    for key in [".aruna/scripts/", ".aruna/scripts/run/script.sh"] {
        assert!(hidden_key(&whole, key), "{key}");
        let folder = ShareTarget::Folder {
            bucket: bucket.clone(),
            prefix: ".aruna/scripts/".to_string(),
        };
        assert!(!hidden_key(&folder, key), "{key}");
    }
    for key in [
        ".aruna",
        ".aruna/",
        ".aruna/notes.txt",
        ".aruna/scripts",
        ".aruna/scripts-old/a.sh",
        ".aruna-notes",
        "data/.aruna/scripts/run/script.sh",
    ] {
        assert!(!hidden_key(&whole, key), "{key}");
    }
}

/// A bucket of `group_id` that was created at `created` (Unix seconds).
fn bucket_of(group_id: Ulid, created: u64) -> BucketInfo {
    BucketInfo {
        group_id,
        created_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(created),
        created_by: UserId::new(Ulid::from_bytes([5; 16]), realm()),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    }
}

// A bucket that got the name of a linked one after the link was made opens only noted content,
// also for older links that note no places or not the dataset.
#[test]
fn later_bucket_closed() {
    for places in [Some(vec![folder("runs/")]), Some(Vec::new()), None] {
        let target = ShareTarget::Dataset {
            document_id: Ulid::from_bytes([7; 16]),
            places,
            contents: vec![[8; 32]],
        };
        let shared = link(target, ShareMode::Read);
        let opens = |created, content| {
            let info = bucket_of(shared.group_id, created);
            opens_place(&shared, &info, ("data", "runs/a"), content, false)
        };
        assert!(opens(99, None) && opens(100, None));
        assert!(!opens(101, None) && opens(101, Some([8; 32])));
    }
}

#[test]
fn noted_places_open() {
    let target = |places| ShareTarget::Dataset {
        document_id: Ulid::from_bytes([7; 16]),
        places: Some(places),
        contents: vec![[8; 32]],
    };
    let object = ShareTarget::Object {
        bucket: "data".into(),
        key: "in".into(),
    };
    let shared = link(target(vec![object, folder("runs/")]), ShareMode::Read);
    let other = bucket_of(Ulid::from_bytes([31; 16]), 1);
    let opens = |key, below| opens_place(&shared, &other, ("data", key), None, below);
    assert!(opens("in", false) && opens("runs/", true) && opens("runs/1/a.txt", false));
    // A noted file opens no folder of its name, and a noted folder none above it.
    assert!(!opens("in", true) && !opens("", true) && !opens("run.txt", false));
    assert!(opens_place(
        &shared,
        &bucket_of(shared.group_id, 1),
        ("data", ""),
        None,
        true
    ));
    // Noted content opens at any key, but only as that content.
    let holds = |hash| opens_place(&shared, &other, ("data", "b.txt"), Some([hash; 32]), false);
    assert!(holds(8) && !holds(9) && !opens("b.txt", false));
}

#[test]
fn noted_buckets_open() {
    let document_id = Ulid::from_bytes([7; 16]);
    let target = |places, contents| ShareTarget::Dataset {
        document_id,
        places,
        contents,
    };
    let bucket = ShareTarget::Bucket {
        bucket: "data".into(),
    };
    let dataset = target(None, Vec::new());
    let places = Some(vec![dataset, bucket]);
    let shared = link(target(places, vec![[8; 32]]), ShareMode::Read);
    let (own, other) = (shared.group_id, Ulid::from_bytes([31; 16]));
    let opens = |group, bucket, below| {
        let info = bucket_of(group, 1);
        opens_place(&shared, &info, (bucket, "in/"), None, below)
    };
    assert!(opens(own, "data", false) && opens(own, "data", true));
    // A later bucket stays closed, and so does one another group makes under a noted name.
    assert!(!opens(own, "later", false) && !opens(own, "later", true));
    assert!(!opens(other, "data", false) && !opens(other, "data", true));
    let held = opens_place(
        &shared,
        &bucket_of(own, 1),
        ("later", "a"),
        Some([8; 32]),
        false,
    );
    assert!(held, "noted content opens where a copy lies");
}
