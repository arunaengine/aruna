//! Tests that a node of the old realm keeps every row the table names, that whatever nobody named
//! stops the run, and that a refused run leaves no new folder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::compare::OpenShards;
use super::kinds::{Kind, kind_of};
use super::rows::{NewRows, OldNode, RowCount, Run, decode};
use super::{MigrateOutput, MigrateRequest, free_space, migrate};
use crate::bundle::tests::{insert, leftovers};
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use crate::tests::fixtures::{built_kinds, named_kind, open_database, write_realm_node};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_DELETE_KEYSPACE, IMPORT_INTENT_KEYSPACE,
    JOB_KEYSPACE, NODE_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, RECENT_INDEX_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::reducer::paths::GROUP_DELETED_PATH;
use aruna_core::reducer::{AdminAttributeVersion, AdminDocumentState};
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group_delete::{
    GroupDeleteCertificate, GroupDeletePhase, GroupDeletePlan, GroupDeleteRecord, MembershipFence,
};
use aruna_core::structs::identity::node_layout::{
    LAYOUT_ROW, MIGRATION_ROW, MigratedValue, encode_layout,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::backend_import::{WriteIntent, WritePrecondition, intent_key};
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::user::id::UserId;
use aruna_ops_identity::migrated::part::OpenChange;
use commonstorage::backup::BackupError;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use std::path::{Path, PathBuf};
use ulid::Ulid;

type CheckHook = Box<dyn Fn(&Path)>;

thread_local! {
    /// Runs on the new database after it was closed and before it is compared.
    pub(super) static BEFORE_CHECK: std::cell::RefCell<Option<CheckHook>> =
        const { std::cell::RefCell::new(None) };
}

/// The folders of one node of the old realm and of its migration.
pub(super) struct OldFolder {
    _dir: tempfile::TempDir,
    pub(super) from: PathBuf,
    pub(super) to: PathBuf,
}

impl OldFolder {
    pub(super) fn new(kind: DatabaseKind, number: u8) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("old"), dir.path().join("new"));
        write_realm_node(&from, kind, number);
        Self {
            _dir: dir,
            from,
            to,
        }
    }

    pub(super) fn run(&self, dry_run: bool) -> Result<MigrateOutput, BackupError> {
        self.run_with(self.compared(), dry_run)
    }

    fn run_with(
        &self,
        open_shards: Option<PathBuf>,
        dry_run: bool,
    ) -> Result<MigrateOutput, BackupError> {
        let request = MigrateRequest {
            from: self.from.clone(),
            to: (!dry_run).then(|| self.to.clone()),
            database: DatabaseKind::detect(&self.from).unwrap().unwrap(),
            craqle_path: None,
            sync_path: None,
            open_shards,
            without: Default::default(),
            abandon_attempts: false,
            dry_run,
        };
        migrate(&request, |_| Ok(u64::MAX))
    }

    /// The result of a comparison whose nodes disagree about every shard, so that this one announces
    /// all it has. None for a node without a realm.
    pub(super) fn compared(&self) -> Option<PathBuf> {
        let main = open_stopped(&self.from, OpenOptions::new().read_only(true)).ok()?;
        let state = node_state(&main).ok()??;
        let configs = main.keyspace(REALM_CONFIG_KEYSPACE, KeyspaceOptions::default());
        let config = configs.ok()?.get(state.realm_id.as_bytes()).ok()??;
        let config: RealmConfigDocument = decode(&config).ok()?;
        let shards = config.strategies.iter().flat_map(|strategy| {
            (0..strategy.shard_count).map(|shard| PlacementRef {
                strategy_id: strategy.strategy_id,
                shard,
            })
        });
        let node = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
        let open = OpenShards {
            realm: state.realm_id.to_string(),
            nodes: vec![node.to_string()],
            shards: shards.collect(),
        };
        let path = self.from.with_file_name("compared.json");
        let _ = std::fs::remove_file(&path);
        open.write(&path).unwrap();
        Some(path)
    }

    /// Adds a group that was deleted long ago, with its event in the form of the old release. If it
    /// is not finished, this node has only confirmed the deletion and never heard of its end.
    pub(super) fn add_deleted(&self, is_finished: bool) -> Ulid {
        let rows = node_rows(&self.from);
        let mut keys = rows
            .keys()
            .filter(|(space, _)| space == REALM_CONFIG_KEYSPACE);
        let (_, realm) = keys.next().unwrap();
        let realm_id = RealmId(realm.as_slice().try_into().unwrap());
        let (group_id, event_id) = (Ulid::from_parts(4, 4), Ulid::from_parts(7, 7));
        let node_id = iroh::SecretKey::from_bytes(&[8; 32]).public();
        let owner = UserId::local(Ulid::from_parts(5, 5), realm_id);
        let plan = GroupDeletePlan {
            request_id: Ulid::from_parts(6, 6),
            group_id,
            realm_id,
            owner,
            requested_by: owner,
            coordinator: node_id,
            nodes: [node_id].into(),
        };
        let record = GroupDeleteRecord {
            plan: plan.clone(),
            phase: GroupDeletePhase::Deleted,
            deleted_by: Some(owner),
            event: None,
        };
        let target = AdminDocumentTarget::Group { group_id };
        let mut state = AdminDocumentState::new(target.clone());
        let version = AdminAttributeVersion {
            value: Some(serde_json::to_string(&record).unwrap()),
            dot: AdminDocumentDot {
                event_id,
                origin_node_id: node_id,
                origin_seq: 1,
            },
        };
        let path = GROUP_DELETED_PATH.to_string();
        state.user_subject_ids.insert(path, version);
        state.applied_event_ids.insert(event_id);
        state.clock.advance(node_id, 1);
        let actor = Actor {
            node_id,
            user_id: owner,
            realm_id,
        };
        let proofs = Vec::new();
        let certificate = Box::new(GroupDeleteCertificate { plan, proofs });
        let op = AdminDocumentOperation::GroupDeleted { certificate };
        let seen = AdminDocumentClock::default();
        let event = (event_id, target, node_id, 1u64, seen, actor, op);
        let old = (&record.plan, &record.phase, record.deleted_by, Some(event));
        let old = postcard::to_allocvec(&old).unwrap();
        assert!(GroupDeleteRecord::from_bytes(&old).is_err());
        let main = open_database(&self.from);
        let cancelled = record.plan.cancelled_key();
        insert(&main, GROUP_DELETE_KEYSPACE, &cancelled, &[1]);
        if !is_finished {
            let pending = [group_id].into();
            let fence = MembershipFence { pending }.entry(realm_id).unwrap();
            insert(&main, fence.0, &fence.1, &fence.2);
            let phase = GroupDeletePhase::Preparing;
            let open = (&record.plan, phase, None::<UserId>, None::<()>);
            let open = postcard::to_allocvec(&open).unwrap();
            insert(&main, GROUP_DELETE_KEYSPACE, &group_id.to_bytes(), &open);
            return group_id;
        }
        insert(&main, GROUP_DELETE_KEYSPACE, &group_id.to_bytes(), &old);
        let (space, key, value) = reducer_state_entry(&state).unwrap();
        insert(&main, space, &key, &value);
        group_id
    }

    pub(super) fn open(&self) -> OldNode {
        let main = open_stopped(&self.from, OpenOptions::new()).unwrap();
        let (sync, graph) = (
            self.from.join("document-sync"),
            self.from.join("craqle/store"),
        );
        OldNode::open(main, &sync, &graph).unwrap()
    }

    /// Runs only the step of the keyspace `name`, and answers the rows it writes.
    pub(super) fn step(&self, name: &str) -> Stepped {
        let old = self.open();
        let database = Database::memory();
        let mut run = Run::new(&old, NewRows::stored(database.clone()));
        let Some(Kind::Step(step)) = kind_of(name) else {
            panic!("{name} has no step");
        };
        step(&mut run, name).unwrap();
        run.new.finish().unwrap();
        Stepped {
            rows: database_rows(&database),
            unreadable: run.counts.iter().filter_map(RowCount::problem).collect(),
            open_changes: run.open_changes,
            notes: run.notes,
        }
    }

    /// The problems of a dry run and of a real one, which leaves nothing behind if it has any.
    fn problems(&self) -> Vec<String> {
        let found = self.run(true).unwrap().problems;
        assert_eq!(self.run(false).unwrap().problems, found);
        assert_eq!(self.to.exists(), found.is_empty());
        assert!(!leftovers(self.from.parent().unwrap()));
        found
    }

    /// Clears the rows that a step moves, so that the others can be compared. The written states
    /// stay, as no document goes without its own.
    fn clear_steps(&self) {
        let folders = [
            ("", ""),
            ("craqle/store", "graph/"),
            ("document-sync", "sync/"),
        ];
        for (folder, prefix) in folders {
            let database = open_database(self.from.join(folder));
            for name in database.keyspace_names().unwrap() {
                let kind = kind_of(&format!("{prefix}{name}"));
                if matches!(kind, Some(Kind::Step(_))) && name != DOCUMENT_STATE_KEYSPACE {
                    let rows = database.keyspace(&name, KeyspaceOptions::default());
                    rows.unwrap().clear().unwrap();
                }
            }
        }
    }
}

/// What one step wrote and told.
pub(super) struct Stepped {
    pub(super) rows: NodeRows,
    pub(super) unreadable: Vec<String>,
    pub(super) open_changes: Vec<OpenChange>,
    pub(super) notes: Vec<String>,
}

#[test]
fn knows_old_nodes() {
    for number in 1..=6 {
        let old = OldFolder::new(named_kind(), number);
        let mut odd = old.problems();
        // The nodes of the second realm were stopped while shards moved.
        let is_moving = |problem: &String| problem.contains("placement changes are not finished");
        assert_eq!(odd.iter().any(is_moving), number > 3, "node {number}");
        odd.retain(|problem| !is_moving(problem));
        assert_eq!(odd, Vec::<String>::new(), "node {number}");
    }
}

#[test]
fn keeps_named_rows() {
    for kind in built_kinds() {
        let old = OldFolder::new(kind, 1);
        old.clear_steps();
        let before = node_rows(&old.from);

        let output = old.run(false).unwrap();

        assert_eq!(output.problems, Vec::<String>::new());
        assert_eq!(node_rows(&old.from), before, "the old node is only read");
        let mut kept = before;
        kept.retain(|(name, _), _| matches!(kind_of(name), Some(Kind::Keep | Kind::Rights)));
        assert!(kept.keys().any(|(name, _)| name == AUTH_KEYSPACE));
        let open = (NODE_STATE_KEYSPACE.to_string(), MIGRATION_ROW.to_vec());
        kept.insert(open, Vec::new());
        // The node announces its own usage, info and watch interest, and brings its part.
        let mut written = node_rows(&old.to);
        written.retain(|(name, key), _| {
            ![SYNC_OUTBOX_KEYSPACE, DOCUMENT_STATE_KEYSPACE].contains(&&name[..])
                && !MigratedValue::is_page(key)
        });
        assert_eq!(written, kept);
        assert!(!leftovers(old.from.parent().unwrap()));
        // An old release must not begin with empty databases in the new folder.
        for name in ["document-sync", "craqle/store"] {
            let begun = Database::open(DatabaseKind::Fjall, old.to.join(name), OpenOptions::new());
            assert!(begun.is_err(), "{name}");
        }
    }
}

#[test]
fn tells_open_uploads() {
    let old = OldFolder::new(named_kind(), 1);
    old.clear_steps();
    let told = |output: &MigrateOutput| {
        let mut notes = output.notes.iter();
        notes.any(|note| note.starts_with("1 entries of writes into linked folders stay"))
    };
    assert!(!told(&old.run(true).unwrap()));
    let intent = WriteIntent {
        key: "report".to_string(),
        version_id: Ulid::from_parts(200, 1),
        backend: BackendRef::Group(Ulid::from_parts(1, 1)),
        created_by: UserId::default(),
        written: Some([9; 32]),
        mover: None,
        condition: WritePrecondition::default(),
        refused: false,
    };
    let key = intent_key(Ulid::from_parts(2, 1), "raw/report", intent.version_id);
    let value = intent.to_bytes().unwrap();
    insert(
        &open_database(&old.from),
        IMPORT_INTENT_KEYSPACE,
        &key,
        &value,
    );
    let output = old.run(true).unwrap();
    assert_eq!(output.problems, Vec::<String>::new());
    assert!(told(&output));
}

#[test]
fn stops_at_unknown() {
    let old = OldFolder::new(named_kind(), 1);
    old.clear_steps();
    // An unknown keyspace counts even without a row.
    let main = open_database(&old.from);
    drop(
        main.keyspace("new-kind", KeyspaceOptions::default())
            .unwrap(),
    );
    insert(&main, RECENT_INDEX_KEYSPACE, b"key", b"");
    drop(main);
    let sync = open_database(old.from.join("document-sync"));
    insert(&sync, "new-records", b"key", b"");
    drop(sync);
    std::fs::write(old.from.join("notes.txt"), b"").unwrap();
    std::fs::create_dir(old.from.join("craqle/other")).unwrap();
    std::fs::write(old.from.join("craqle/store/copy"), b"").unwrap();

    let problems = old.problems();

    let expected = ["new-kind", RECENT_INDEX_KEYSPACE, "new-records"];
    assert_eq!(problems.len(), expected.len(), "{problems:?}");
    for name in expected {
        assert!(
            problems.iter().any(|problem| problem.contains(name)),
            "{name}"
        );
    }
    // A file that belongs to no database harms nothing where it is.
    let notes = old.run(true).unwrap().notes;
    for name in ["notes.txt", "craqle/other", "craqle/store/copy"] {
        let note = format!("{} is not taken", old.from.join(name).display());
        assert!(notes.iter().any(|told| told.starts_with(&note)), "{name}");
    }
}

#[test]
fn refuses_other_forms() {
    let old = OldFolder::new(named_kind(), 1);
    let refusal = || old.run(true).unwrap_err().to_string();
    let main = || open_database(&old.from);
    insert(&main(), NODE_STATE_KEYSPACE, LAYOUT_ROW, &encode_layout(4));
    assert!(refusal().contains("newer"), "{}", refusal());
    insert(&main(), NODE_STATE_KEYSPACE, LAYOUT_ROW, &encode_layout(3));
    insert(&main(), "graph/quads", b"key", b"");
    assert!(refusal().contains("already"), "{}", refusal());
}

#[test]
fn refuses_foreign_shards() {
    let old = OldFolder::new(named_kind(), 1);
    let path = old.from.with_file_name("shards.json");
    let request = MigrateRequest {
        from: old.from.clone(),
        to: None,
        database: named_kind(),
        craqle_path: None,
        sync_path: None,
        open_shards: Some(path.clone()),
        without: Default::default(),
        abandon_attempts: false,
        dry_run: true,
    };
    let state = node_state(&open_database(&old.from)).unwrap().unwrap();
    let realm = state.realm_id.to_string();
    let reasons = [
        ("another", "the shards of realm another"),
        (&realm, "without the file of this node"),
    ];
    for (realm, reason) in reasons {
        let foreign = format!(r#"{{"realm": "{realm}", "nodes": ["another"], "shards": {{}}}}"#);
        std::fs::write(&path, foreign).unwrap();
        let refused = migrate(&request, |_| Ok(u64::MAX)).unwrap_err();
        assert!(refused.to_string().contains(reason), "{refused}");
    }
}

// An old deletion ends its dataset on every node, so the operator reads how many there are.
#[test]
fn deletions_are_told() {
    let old = OldFolder::new(named_kind(), 1);
    let output = old.run_with(None, false).unwrap();
    assert_eq!(output.problems, Vec::<String>::new());
    let told = |note: &String| note.contains("deleted here, which ends them on all nodes");
    assert!(output.notes.iter().any(told), "{:?}", output.notes);
    assert!(old.to.exists());
}

#[test]
fn needs_free_space() {
    let old = OldFolder::new(named_kind(), 1);
    let request = MigrateRequest {
        from: old.from.clone(),
        to: Some(old.to.clone()),
        database: named_kind(),
        craqle_path: None,
        sync_path: None,
        open_shards: None,
        without: Default::default(),
        abandon_attempts: false,
        dry_run: false,
    };
    let refused = migrate(&request, |_| Ok(100)).unwrap_err().to_string();
    assert!(refused.contains("free space"), "{refused}");
    assert!(!old.to.exists() && !leftovers(old.from.parent().unwrap()));
    assert!(free_space(&old.from).unwrap() > 100);
}

#[test]
fn finds_damaged_rows() {
    let old = OldFolder::new(named_kind(), 1);
    old.clear_steps();
    let damages: [fn(&Path); 3] = [
        |folder| insert(&open_database(folder), JOB_KEYSPACE, b"one more", b""),
        |folder| {
            let rows = open_database(folder).keyspace(JOB_KEYSPACE, KeyspaceOptions::default());
            let rows = rows.unwrap();
            let (key, _) = rows.iter().next().unwrap().into_inner().unwrap();
            rows.insert(key, &b"changed"[..]).unwrap();
        },
        |folder| {
            let rows = open_database(folder).keyspace(JOB_KEYSPACE, KeyspaceOptions::default());
            let rows = rows.unwrap();
            let (key, _) = rows.iter().next().unwrap().into_inner().unwrap();
            rows.remove(key).unwrap();
        },
    ];
    for damage in damages {
        BEFORE_CHECK.set(Some(Box::new(damage)));
        let error = old.run(false).unwrap_err().to_string();
        BEFORE_CHECK.set(None);
        assert!(error.contains("differs"), "{error}");
        assert!(!old.to.exists());
        assert!(!leftovers(old.from.parent().unwrap()));
    }
}
