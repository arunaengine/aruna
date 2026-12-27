//! Tests that each trace of release 3.0.0-alpha.232 tells it from the earlier one, and that its
//! revoked tokens keep their ends, so that no valid key is deleted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::OldFolder;
use super::super::{MigrateOutput, MigrateRequest, Migration, migrate_from};
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::node_rows;
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::admin_documents::{AdminDocumentDot, AdminDocumentTarget};
use aruna_core::auth::{LASTING_GRANT_SECS, user_cutoff_expiry, user_cutoff_hash};
use aruna_core::calls::IoError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    ADMIN_AUDIT_KEYSPACE, NODE_STATE_KEYSPACE, OWNER_SECRETS_KEYSPACE, REALM_CONFIG_KEYSPACE,
    USER_ACCESS_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::reducer::AdminAttributeVersion;
use aruna_core::reducer::revocation::revoked_token_path;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::node_layout::SOURCE_ROW;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::access::cutoff::{CutoffSweepConfig, CutoffSweepOperation};
use aruna_ops_work::jobs::fence::{LiftFenceOperation, RaiseFenceOperation};
use aruna_ops_work::node::catch_up::RefreshContactOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use std::path::Path;
use ulid::Ulid;

const DAY: u64 = 24 * 60 * 60;

/// Leaves a trace on an old node.
type Leave<'a> = &'a dyn Fn(&OldFolder);

/// Leaves the row that every server of the later release has after its first contact.
pub(in crate::migrate) fn mark_later(folder: &OldFolder) {
    let contact = 1_000_u64.to_be_bytes();
    let main = open_database(&folder.from);
    insert(
        &main,
        COMPUTE_DEPARTURE_KEYSPACE,
        LAST_CONTACT_KEY,
        &contact,
    );
}

/// An old node of the later release, open for its steps.
pub(in crate::migrate) fn open_later(folder: &OldFolder) -> OldNode {
    let mut old = folder.open();
    old.release = Release::Alpha232;
    old
}

/// Runs `migrate` with the release that the operator names.
fn run(
    folder: &OldFolder,
    named: Option<Release>,
    dry_run: bool,
) -> Result<MigrateOutput, BackupError> {
    let request = MigrateRequest {
        from: folder.from.clone(),
        to: (!dry_run).then(|| folder.to.clone()),
        database: named_kind(),
        craqle_path: None,
        sync_path: None,
        open_shards: folder.compared(),
        without: Default::default(),
        abandon_attempts: false,
        dry_run,
    };
    match migrate_from(&request, named, |_| Ok(u64::MAX))? {
        Migration::Done(output) => Ok(*output),
        other => panic!("nothing was migrated: {other:?}"),
    }
}

/// Records in the settings and in their state that every login of `owner` from before `cutoff` ended,
/// as the later release does. Nothing else is revoked.
pub(in crate::migrate) fn cut_off(folder: &OldFolder, owner: UserId, cutoff: u64, ends_at: u64) {
    let old = folder.open();
    let (mut config, realm_id) = (old.config().unwrap().clone(), old.realm);
    let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
    let state = old.get(DOCUMENT_STATE_KEYSPACE, &key).unwrap().unwrap();
    let (mut state, node) = (decode::<AdminDocumentState>(&state).unwrap(), old.node);
    drop(old);
    state
        .user_subject_ids
        .retain(|path, _| revoked_token_entry(path).is_none());
    state.equivalent_value_dots.clear();
    let hash = user_cutoff_hash(&owner);
    let version = AdminAttributeVersion {
        value: Some(ends_at.to_string()),
        dot: AdminDocumentDot {
            event_id: Ulid::from_parts(cutoff * 1000, 1),
            origin_node_id: node,
            origin_seq: state.clock.sequence_for(node),
        },
    };
    let path = revoked_token_path(&hash, ends_at, &owner);
    state.user_subject_ids.insert(path, version);
    config.revoked_tokens = vec![TokenRevocation {
        token_hash: hash,
        expires_at: ends_at,
    }];
    (config.revocation_floor, state.revocation_floor) = (cutoff, cutoff);
    let main = open_database(&folder.from);
    let config = postcard::to_allocvec(&config).unwrap();
    insert(&main, REALM_CONFIG_KEYSPACE, realm_id.as_bytes(), &config);
    let state = postcard::to_allocvec(&state).unwrap();
    insert(&main, DOCUMENT_STATE_KEYSPACE, &key, &state);
}

fn first_user(folder: &OldFolder) -> UserId {
    let accesses = node_rows(&folder.from).into_iter();
    let mut accesses = accesses.filter(|((space, _), _)| space == USER_ACCESS_KEYSPACE);
    let (_, access) = accesses.next().expect("the node has an S3 key");
    decode::<UserAccess>(&access).unwrap().user_identity
}

#[test]
fn packed_realms_known() {
    for number in 1..=6 {
        let old = OldFolder::new(named_kind(), number).open();
        // Neither the old release nor the first program leaves one of these rows.
        for key in [LAST_CONTACT_KEY, START_FENCE_KEY] {
            assert_eq!(old.get(COMPUTE_DEPARTURE_KEYSPACE, key).unwrap(), None);
        }
        assert_eq!(later_traces(&old).unwrap(), Vec::<String>::new());
        assert_eq!(Release::of(&old, None).unwrap(), Release::Alpha159);
        let named = Release::of(&old, Some(Release::Alpha232)).unwrap();
        assert_eq!(named, Release::Alpha232);
    }
}

#[test]
fn each_trace_decides() {
    let folder = OldFolder::new(named_kind(), 1);
    let owner = first_user(&folder);
    let traces: [(&str, Leave<'_>); 4] = [
        ("last_contact", &mark_later),
        // A server that never met a management node has only its fence.
        ("start_fence", &|folder| {
            let main = open_database(&folder.from);
            insert(&main, COMPUTE_DEPARTURE_KEYSPACE, START_FENCE_KEY, b"");
        }),
        (ADMIN_AUDIT_KEYSPACE, &|folder| {
            insert(
                &open_database(&folder.from),
                ADMIN_AUDIT_KEYSPACE,
                b"key",
                b"",
            );
        }),
        ("the end of a revoked token", &|folder| {
            cut_off(folder, owner, 20 * DAY, user_cutoff_expiry(20 * DAY));
        }),
    ];
    for (trace, leave) in traces {
        let folder = OldFolder::new(named_kind(), 1);
        leave(&folder);
        let old = folder.open();
        assert_eq!(
            Release::of(&old, None).unwrap(),
            Release::Alpha232,
            "{trace}"
        );
        let refused = Release::of(&old, Some(Release::Alpha159)).unwrap_err();
        assert!(refused.to_string().contains(trace), "{refused}");
    }
}

/// Runs an operation of a starting server on its stopped folder.
async fn start_step<O: Operation<Error = IoError> + Send + 'static>(folder: &OldFolder, step: O) {
    let (kind, path) = (named_kind(), folder.from.to_str().unwrap());
    let policy = FjallPersistPolicy::default();
    let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL).unwrap();
    let context = DriverContext::storage_only(storage.clone());
    drive(step, &context).await.unwrap();
    drop(context);
    storage.close().await;
}

/// The moments of a first start on the folder that the later release may be stopped at. Its own
/// operations write the rows, which have the same form today.
#[tokio::test]
async fn first_start_known() {
    let folder = OldFolder::new(named_kind(), 1);
    let release = |folder: &OldFolder, named| Release::of(&folder.open(), named).unwrap();
    let (node, realm) = {
        let old = folder.open();
        (old.node, old.realm)
    };
    // Stopped before the fence: nothing tells the release, so the operator has to name it.
    let timers = open_database(&folder.from).existing_keyspace(TASK_TIMER_KEYSPACE);
    timers.unwrap().unwrap().clear().unwrap();
    let asked = Release::of(&folder.open(), None).unwrap_err().to_string();
    for (named, stored) in [
        (Release::Alpha159, Release::Alpha159),
        (Release::Alpha231, Release::Alpha232),
        (Release::Alpha232, Release::Alpha232),
    ] {
        assert_eq!(release(&folder, Some(named)), stored);
        assert!(asked.contains(&named.to_string()), "{asked}");
    }
    // Stopped later in its first start, or started once and never met a management node.
    start_step(&folder, RaiseFenceOperation::new(node, realm)).await;
    let row = |folder: &OldFolder, key: &[u8]| {
        let old = folder.open();
        old.get(COMPUTE_DEPARTURE_KEYSPACE, key).unwrap().is_some()
    };
    assert!(row(&folder, START_FENCE_KEY) && !row(&folder, LAST_CONTACT_KEY));
    assert_eq!(release(&folder, None), Release::Alpha232);
    // Met one. The time is there before the fence goes, so one of both rows always is.
    start_step(&folder, RefreshContactOperation::new(1_000, false)).await;
    assert!(row(&folder, START_FENCE_KEY) && row(&folder, LAST_CONTACT_KEY));
    start_step(&folder, LiftFenceOperation::new(node, realm)).await;
    assert!(!row(&folder, START_FENCE_KEY));
    assert_eq!(release(&folder, None), Release::Alpha232);
}

/// A session that is taken back a week after its end cuts off from its start, so that end looks like
/// one of the earlier release. It must not count as a trace of either.
#[test]
fn early_ends_unclear() {
    let folder = OldFolder::new(named_kind(), 1);
    let owner = first_user(&folder);
    let ends_at = user_cutoff_expiry(20 * DAY - 15 * DAY / 2);
    cut_off(&folder, owner, 20 * DAY, ends_at);
    assert!(later_traces(&folder.open()).unwrap().is_empty());
    mark_later(&folder);

    let output = run(&folder, None, true).unwrap();

    let named = |note: &String| note.contains("before release 3.0.0-alpha.230");
    let note = output.notes.iter().find(|note| named(note)).unwrap();
    assert!(note.starts_with("1 ") && note.contains(&owner.to_string()));
}

#[test]
fn migrated_node_noted() {
    let (earlier, later) = (
        OldFolder::new(named_kind(), 1),
        OldFolder::new(named_kind(), 1),
    );
    for (folder, named) in [(&earlier, None), (&later, Some(Release::Alpha232))] {
        assert_eq!(
            run(folder, named, false).unwrap().problems,
            Vec::<String>::new()
        );
    }
    let noted = |folder: &OldFolder| {
        let row = (NODE_STATE_KEYSPACE.to_string(), SOURCE_ROW.to_vec());
        node_rows(&folder.to).remove(&row)
    };
    assert_eq!(noted(&earlier), None);
    let note = noted(&later).unwrap();
    assert_eq!(Release::noted(Some(&note)).unwrap(), Release::Alpha232);
    assert_eq!(Release::noted(None).unwrap(), Release::Alpha159);
    assert!(Release::noted(Some(b"another")).is_err());
}

/// How many S3 keys the node deletes at `now` with the settings of `folder`.
async fn swept_keys(folder: &Path, node: NodeId, realm_id: RealmId, now: u64) -> usize {
    let (kind, path) = (named_kind(), folder.to_str().unwrap());
    let policy = FjallPersistPolicy::default();
    let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL);
    let context = DriverContext::storage_only(storage.unwrap());
    let sweep = CutoffSweepOperation::new(CutoffSweepConfig {
        realm_id,
        node_id: node,
        now,
    });
    drive(sweep, &context).await.unwrap()
}

/// The dangerous case: a second move of the ends would delete the keys that an account got in the
/// week after its cut-off.
#[tokio::test]
async fn valid_keys_stay() {
    const CUTOFF: u64 = 2_000_000_000;
    let mut deleted = Vec::new();
    for named in [None, Some(Release::Alpha232)] {
        let folder = OldFolder::new(named_kind(), 1);
        let owner = first_user(&folder);
        // Both numbers are those of the later release. The trace is only left for the second run.
        let ends_at = user_cutoff_expiry(CUTOFF);
        cut_off(&folder, owner, CUTOFF, ends_at);
        let (node, realm) = {
            let old = folder.open();
            (old.node, old.realm)
        };
        let main = open_database(&folder.from);
        let accesses = main.keyspace(USER_ACCESS_KEYSPACE, Default::default());
        let accesses = accesses.unwrap();
        let (_, access) = accesses.iter().next().unwrap().into_inner().unwrap();
        let access: UserAccess = decode(&access).unwrap();
        accesses.clear().unwrap();
        for (day, made_at) in [(1, CUTOFF - DAY), (2, CUTOFF + DAY)] {
            let access_key = Ulid::from_parts(made_at * 1000, day).to_string();
            let access = UserAccess {
                access_key: access_key.clone(),
                user_identity: owner,
                issued_by: *node.as_bytes(),
                revoked_at: None,
                expiry: std::time::UNIX_EPOCH + std::time::Duration::from_secs(CUTOFF + 300 * DAY),
                ..access.clone()
            };
            let row = postcard::to_allocvec(&access).unwrap();
            accesses.insert(access_key.as_bytes(), &row[..]).unwrap();
        }
        if named.is_none() {
            // What a migration as from the earlier release would do.
            let name = REALM_CONFIG_KEYSPACE;
            let rows = main.keyspace(name, Default::default()).unwrap();
            let stored = rows.get(realm.as_bytes()).unwrap().unwrap();
            let mut config: RealmConfigDocument = decode(&stored).unwrap();
            config.revoked_tokens[0].expires_at += LASTING_GRANT_SECS;
            let moved = postcard::to_allocvec(&config).unwrap();
            rows.insert(realm.as_bytes(), &moved[..]).unwrap();
        }
        drop((accesses, main));
        let settings = match named {
            None => folder.from.clone(),
            Some(_) => {
                let before = node_rows(&folder.from);
                let output = run(&folder, named, false).unwrap();
                assert_eq!(output.problems, Vec::<String>::new());
                let after = node_rows(&folder.to);
                let same = [REALM_CONFIG_KEYSPACE, DOCUMENT_STATE_KEYSPACE];
                for (row, value) in &before {
                    assert!(!same.contains(&&row.0[..]) || after[row] == *value);
                }
                folder.to.clone()
            }
        };
        deleted.push(swept_keys(&settings, node, realm, CUTOFF + 2 * DAY).await);
    }
    assert_eq!(
        deleted,
        [2, 1],
        "a second move deletes the key from after the cut-off"
    );
}

#[test]
fn stage_folder_left() {
    let folder = OldFolder::new(named_kind(), 1);
    std::fs::create_dir(folder.from.join("vfs-stage")).unwrap();
    let problems = |named| run(&folder, named, true).unwrap().problems;
    let is_told = |named| {
        let notes = run(&folder, named, true).unwrap().notes;
        notes.iter().any(|note| note.contains("vfs-stage"))
    };
    assert!(is_told(None) && !is_told(Some(Release::Alpha232)));
    assert_eq!(problems(Some(Release::Alpha232)), Vec::<String>::new());
    insert(
        &open_database(&folder.from),
        OWNER_SECRETS_KEYSPACE,
        b"odd",
        b"odd",
    );
    assert!(problems(None)[0].contains(OWNER_SECRETS_KEYSPACE));
}
