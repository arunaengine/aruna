//! Tests folder sync decisions: adds, unchanged replaces, drift, deletes and local changes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::structs::identity::realm::RealmId;

// A member reads the receipt of a pulled version from its tags, as the coordinator keyed it.
#[test]
fn tags_name_receipt() {
    let device = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let source = VersionedObjectArn::new(
        RealmId::from_bytes([4; 32]),
        device,
        "folder".to_string(),
        "note.txt".to_string(),
        Ulid::from_bytes([2; 16]),
    )
    .unwrap();
    let pull = |deleted| SyncPull {
        source: source.clone(),
        blake3: None,
        size: 4,
        target_bucket: "lab".to_string(),
        target_key: "a/note.txt".to_string(),
        deleted,
        expected_head: None,
    };
    let tags = std::collections::HashMap::from([
        (SYNC_VERSION_TAG.to_string(), source.version.to_string()),
        (ORIGIN_DEVICE_TAG.to_string(), device.to_string()),
    ]);
    let target = ("lab", "a/note.txt");
    for deleted in [false, true] {
        let expected = pull(deleted).receipt_key().unwrap();
        assert_eq!(tagged_receipt(target, &tags, deleted), Some(expected));
    }
    let untagged = std::collections::HashMap::new();
    assert_eq!(tagged_receipt(target, &untagged, false), None);
}

fn base(fingerprint: &str, hash: u8, remote: Option<Ulid>) -> SyncBase {
    SyncBase {
        synced: remote.map(|remote_version_id| SyncedBytes {
            fingerprint: fingerprint.to_string(),
            blake3: [hash; 32],
            size: 4,
            remote_version_id,
        }),
        local_version_id: None,
        synced_at_ms: 1,
        entry: EntryState::InSync,
        pending_at: None,
        local: None,
        remote: None,
    }
}

fn synced(fingerprint: &str, hash: u8, remote: Ulid) -> SyncedBytes {
    SyncedBytes {
        fingerprint: fingerprint.to_string(),
        blake3: [hash; 32],
        size: 4,
        remote_version_id: remote,
    }
}

fn observed(fingerprint: &str, hash: Option<u8>) -> Observed {
    Observed {
        fingerprint: fingerprint.to_string(),
        size: 4,
        blake3: hash.map(|byte| [byte; 32]),
        modified_at_ms: None,
        version_id: None,
        stat: None,
    }
}

fn head(version: Ulid, hash: Option<u8>, deleted: bool) -> RemoteHead {
    RemoteHead {
        relative: "note.txt".to_string(),
        version_id: version,
        size: 4,
        blake3: hash.map(|byte| [byte; 32]),
        modified_at_ms: None,
        deleted,
    }
}

fn two_way() -> SyncPolicy {
    SyncPolicy {
        mode: FolderMode::TwoWay,
        propagate_deletes: true,
    }
}

#[test]
fn adds_remote_file() {
    // A file that does not exist locally may always be added, guarded.
    let remote = head(Ulid::from_bytes([1u8; 16]), Some(3), false);
    assert_eq!(
        decide(two_way(), None, None, Some(&remote)),
        SyncAction::Materialize {
            remote_version: remote.version_id,
            guard: WriteGuard::MustNotExist,
        }
    );
}

#[test]
fn replaces_unchanged_file() {
    // The one automatic overwrite: fingerprint AND blake3 equal the base.
    let old = Ulid::from_bytes([1u8; 16]);
    let new = Ulid::from_bytes([2u8; 16]);
    let base = base("4-1", 9, Some(old));
    let local = observed("4-1", Some(9));
    let remote = head(new, Some(7), false);
    assert_eq!(
        decide(two_way(), Some(&local), Some(&base), Some(&remote)),
        SyncAction::Materialize {
            remote_version: new,
            guard: synced("4-1", 9, old).guard(),
        }
    );
}

#[test]
fn keeps_drifted_file() {
    // A changed local file is never replaced: the remote lands beside it.
    let old = Ulid::from_bytes([1u8; 16]);
    let new = Ulid::from_bytes([2u8; 16]);
    let base = base("4-1", 9, Some(old));
    let local = observed("4-2", Some(5));
    let remote = head(new, Some(7), false);
    assert_eq!(
        decide(two_way(), Some(&local), Some(&base), Some(&remote)),
        SyncAction::ConflictCopy {
            remote_version: new,
            upload: true,
        }
    );
}

#[test]
fn refuses_stale_fingerprint() {
    // A same-size rewrite that keeps the hash unknown must not count as the
    // base: an unknown strong hash can never satisfy a match.
    let synced = synced("4-1", 9, Ulid::from_bytes([1u8; 16]));
    assert!(!synced.matches(&observed("4-1", None)));
    assert!(!synced.matches(&observed("4-1", Some(8))));
    assert!(synced.matches(&observed("4-1", Some(9))));
}

#[test]
fn ignores_unacked_base() {
    // A row the realm never acknowledged is no base at all: it may not
    // authorise a replace, and it decides like an unknown path.
    let unacked = base("4-1", 9, None);
    let local = observed("4-1", Some(9));
    let remote = head(Ulid::from_bytes([2u8; 16]), Some(7), false);
    assert_eq!(
        decide(two_way(), Some(&local), Some(&unacked), Some(&remote)),
        SyncAction::ConflictCopy {
            remote_version: remote.version_id,
            upload: false,
        }
    );
    assert_eq!(
        decide(two_way(), Some(&local), Some(&unacked), None),
        SyncAction::Upload { deleted: false }
    );
}

#[test]
fn publishes_edit_delete() {
    // The realm deleted the object and the owner edited the file: the edit
    // wins locally and becomes the next realm version.
    let old = Ulid::from_bytes([1u8; 16]);
    let base = base("4-1", 9, Some(old));
    let changed = observed("4-9", Some(3));
    let marker = head(Ulid::from_bytes([2u8; 16]), None, true);
    assert_eq!(
        decide(two_way(), Some(&changed), Some(&base), Some(&marker)),
        SyncAction::Upload { deleted: false }
    );
}

#[test]
fn holds_delete_marker() {
    // A delete marker with `propagate_deletes` off must not republish the
    // local deletion, and the entry stays reported.
    let old = Ulid::from_bytes([1u8; 16]);
    let base = base("4-1", 9, Some(old));
    let marker = head(old, None, true);
    let keep = SyncPolicy {
        propagate_deletes: false,
        ..two_way()
    };
    assert_eq!(
        decide(keep, None, Some(&base), Some(&marker)),
        SyncAction::Forget
    );
    assert_eq!(decide(keep, None, Some(&base), None), SyncAction::Forget);
}

#[test]
fn holds_unknown_base() {
    // Two files under one path with no base: neither side is replaced.
    let remote = head(Ulid::from_bytes([2u8; 16]), Some(7), false);
    let local = observed("4-1", Some(9));
    assert_eq!(
        decide(two_way(), Some(&local), None, Some(&remote)),
        SyncAction::ConflictCopy {
            remote_version: remote.version_id,
            upload: false,
        }
    );
}

#[test]
fn adopts_equal_bytes() {
    let hash = 7u8;
    let remote = head(Ulid::from_bytes([2u8; 16]), Some(hash), false);
    let local = observed("4-1", Some(hash));
    assert_eq!(
        decide(two_way(), Some(&local), None, Some(&remote)),
        SyncAction::AdoptBase
    );
    // Both sides moved to the same bytes, as after the owner chose the realm's version.
    let base = base("4-0", 9, Some(Ulid::from_bytes([1u8; 16])));
    assert_eq!(
        decide(two_way(), Some(&local), Some(&base), Some(&remote)),
        SyncAction::AdoptBase
    );
}

#[test]
fn keeps_deleted_remote() {
    // A remote deletion never removes a local file, changed or not.
    let old = Ulid::from_bytes([1u8; 16]);
    let base = base("4-1", 9, Some(old));
    let remote = head(Ulid::from_bytes([2u8; 16]), None, true);
    let unchanged = observed("4-1", Some(9));
    let expected = SyncAction::Report(EntryState::RemoteDeleted {
        remote_version: old,
    });
    assert_eq!(
        decide(two_way(), Some(&unchanged), Some(&base), Some(&remote)),
        expected
    );
    assert_eq!(
        decide(two_way(), Some(&unchanged), Some(&base), None),
        expected
    );
}

#[test]
fn uploads_local_change() {
    let old = Ulid::from_bytes([1u8; 16]);
    let base = base("4-1", 9, Some(old));
    let local = observed("4-2", Some(5));
    let remote = head(old, Some(9), false);
    assert_eq!(
        decide(two_way(), Some(&local), Some(&base), Some(&remote)),
        SyncAction::Upload { deleted: false }
    );
    assert_eq!(
        decide(two_way(), Some(&local), None, None),
        SyncAction::Upload { deleted: false }
    );
}

#[test]
fn propagates_local_delete() {
    let old = Ulid::from_bytes([1u8; 16]);
    let base = base("4-1", 9, Some(old));
    let remote = head(old, Some(9), false);
    assert_eq!(
        decide(two_way(), None, Some(&base), Some(&remote)),
        SyncAction::Upload { deleted: true }
    );
    let keep = SyncPolicy {
        propagate_deletes: false,
        ..two_way()
    };
    assert_eq!(
        decide(keep, None, Some(&base), Some(&remote)),
        SyncAction::Report(EntryState::LocalDeleted)
    );
}

#[test]
fn restores_changed_remote() {
    // The owner deleted the file and the realm changed it: adding the newer
    // remote version back loses nothing that is still on disk.
    let base = base("4-1", 9, Some(Ulid::from_bytes([1u8; 16])));
    let remote = head(Ulid::from_bytes([2u8; 16]), Some(7), false);
    assert_eq!(
        decide(two_way(), None, Some(&base), Some(&remote)),
        SyncAction::Materialize {
            remote_version: remote.version_id,
            guard: WriteGuard::MustNotExist,
        }
    );
}

#[test]
fn forgets_absent_entry() {
    let base = base("4-1", 9, Some(Ulid::from_bytes([1u8; 16])));
    assert_eq!(
        decide(two_way(), None, Some(&base), None),
        SyncAction::Forget
    );
    assert_eq!(decide(two_way(), None, None, None), SyncAction::Nothing);
}

#[test]
fn upload_only_ignores() {
    // An upload-only folder never writes to disk, whatever the realm holds.
    let policy = SyncPolicy {
        mode: FolderMode::UploadOnly,
        propagate_deletes: true,
    };
    let remote = head(Ulid::from_bytes([2u8; 16]), Some(7), false);
    assert_eq!(
        decide(policy, None, None, Some(&remote)),
        SyncAction::Nothing
    );
    let local = observed("4-1", Some(9));
    assert_eq!(
        decide(policy, Some(&local), None, Some(&remote)),
        SyncAction::Upload { deleted: false }
    );
}

#[test]
fn download_never_publishes() {
    let policy = SyncPolicy {
        mode: FolderMode::DownloadOnly,
        propagate_deletes: true,
    };
    let synced = Ulid::from_bytes([2u8; 16]);
    let base = base("4-1", 9, Some(synced));
    let edited = observed("4-2", Some(8));
    let newer = head(Ulid::from_bytes([3u8; 16]), Some(7), false);
    // A local edit or a new local file stays local.
    assert_eq!(
        decide(
            policy,
            Some(&edited),
            Some(&base),
            Some(&head(synced, Some(9), false))
        ),
        SyncAction::Nothing
    );
    assert_eq!(
        decide(policy, Some(&edited), None, None),
        SyncAction::Nothing
    );
    // A local deletion is reported, never propagated.
    assert_eq!(
        decide(
            policy,
            None,
            Some(&base),
            Some(&head(synced, Some(9), false))
        ),
        SyncAction::Report(EntryState::LocalDeleted)
    );
    // A remote update replaces only the unchanged base, else lands beside the edit.
    assert_eq!(
        decide(
            policy,
            Some(&observed("4-1", Some(9))),
            Some(&base),
            Some(&newer)
        ),
        SyncAction::Materialize {
            remote_version: newer.version_id,
            guard: base.synced.as_ref().expect("synced").guard(),
        }
    );
    assert_eq!(
        decide(policy, Some(&edited), Some(&base), Some(&newer)),
        SyncAction::ConflictCopy {
            remote_version: newer.version_id,
            upload: false,
        }
    );
}

#[test]
fn maps_prefix_keys() {
    let binding = RemoteBinding {
        node_id: NodeId::from_bytes(&[3u8; 32]).expect("node id parses"),
        bucket: "shared".to_string(),
        prefix: "notes/".to_string(),
    };
    assert_eq!(binding.remote_key("a/b.txt"), "notes/a/b.txt");
    assert_eq!(
        binding.relative_path("notes/a/b.txt").as_deref(),
        Some("a/b.txt")
    );
    assert_eq!(binding.relative_path("other/b.txt"), None);
}

#[test]
fn record_roundtrip() {
    let realm_id = RealmId::from_bytes([5u8; 32]);
    let folder = SyncedFolder {
        folder_id: Ulid::from_bytes([1u8; 16]),
        root: "/home/ada/data".to_string(),
        local_bucket: "data".to_string(),
        group_id: Ulid::from_bytes([2u8; 16]),
        remote: RemoteBinding {
            node_id: NodeId::from_bytes(&[3u8; 32]).expect("node id parses"),
            bucket: "shared".to_string(),
            prefix: String::new(),
        },
        mode: FolderMode::TwoWay,
        propagate_deletes: true,
        state: FolderState::Active,
        created_by: UserId::new(Ulid::from_bytes([4u8; 16]), realm_id),
        created_at_ms: 7,
        last_reconcile_ms: None,
        last_error: None,
        last_error_ms: None,
        observed_files: 0,
        list_cursor: None,
    };
    assert_eq!(
        SyncedFolder::from_bytes(&folder.to_bytes().expect("folder encodes")).expect("decodes"),
        folder
    );
    let base = base("4-1", 9, Some(Ulid::from_bytes([1u8; 16])));
    assert_eq!(
        SyncBase::from_bytes(&base.to_bytes().expect("base encodes")).expect("decodes"),
        base
    );
}

#[test]
fn rejects_wide_page() {
    // A peer may not answer with a page larger than the contract allows.
    let heads = vec![head(Ulid::from_bytes([1u8; 16]), None, false); MAX_SYNC_PAGE + 1];
    assert!(SyncVersionPage::new(heads.clone(), None).is_err());
    let parts = SyncPageParts {
        heads,
        next_cursor: None,
    };
    let encoded = postcard::to_allocvec(&parts).expect("parts encode");
    assert!(postcard::from_bytes::<SyncVersionPage>(&encoded).is_err());
    assert!(SyncVersionPage::new(Vec::new(), None).is_ok());
}

#[test]
fn clamps_page_limit() {
    assert_eq!(SyncPageLimit::new(usize::MAX).get(), MAX_SYNC_PAGE);
    assert_eq!(SyncPageLimit::new(0).get(), 1);
    let over = postcard::to_allocvec(&(MAX_SYNC_PAGE + 1)).expect("limit encodes");
    assert!(postcard::from_bytes::<SyncPageLimit>(&over).is_err());
}
