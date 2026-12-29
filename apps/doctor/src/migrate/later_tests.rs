//! Tests that open work of release 3.0.0-alpha.232 stops the migration by name, that plugins find
//! their open work again, and that each loss is told before the first step already.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::check::{Check, CheckRequest, ODD_HISTORY};
use super::super::forms::read_row;
use super::super::kinds::{Kind, kind_in};
use super::super::release::tests::{cut_off, mark_later, open_later};
use super::super::rows::NewRows;
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, database_rows, node_rows};
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::auth::user_cutoff_expiry;
use aruna_core::automation::firing::TriggerPayload;
use aruna_core::automation::keys::{firing_key, record_key};
use aruna_core::automation::record::{Lifecycle, PendingChange, Stage};
use aruna_core::install_work::{Binding, Identity, row_key};
use aruna_core::plugin_installs::{InstallState, PluginInstall};
use aruna_core::plugin_runs::{JOURNAL_ROW, SourceEvent, journal_entries, journal_key};
use aruna_core::reducer::paths::{CONFIG_POLICIES_PATH, GROUP_POLICIES_PATH};
use aruna_core::request_policy::PolicyKind;
use aruna_core::structs::execution::job::input::{
    CapturedInput, ExecutionSpec, InputContent, InputMode, InputSelection, InputSource,
};
use aruna_core::structs::execution::job::local::{JobRecord, job_record_key};
use aruna_core::structs::execution::workflow_run::{
    PrecapturedInput, head_key, run_key, waiting_key,
};
use aruna_core::structs::identity::realm::TokenRevocation;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::replication::{ArunaArn, VersionedObjectArn};
use aruna_core::structs::storage::transition::{TransitionKind, TransitionTarget};
use aruna_core::structs::storage::vfs::{CLOSE_TAG, STAGE_TAG};
use aruna_core::structs::sync_relationship::{SyncMode, SyncState};
use aruna_core::user::id::UserId;
use aruna_ops_work::plugins::replay::CoverageRow;
use commonstorage::Database;

const GROUP: GroupId = Ulid::from_parts(1, 1);

fn user() -> UserId {
    UserId::local(Ulid::from_parts(2, 2), RealmId([3; 32]))
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn workflow_run(node_id: NodeId, state: RunState) -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: Ulid::from_parts(7, 7),
        realm_id: RealmId([3; 32]),
        group_id: GROUP,
        workflow_id: Ulid::from_parts(8, 8),
        workflow_name: "count reads".to_string(),
        version: 1,
        lineage: Ulid::from_parts(7, 7),
        state,
        node_id,
        created_by: user(),
        created_at_ms: 1,
        finished_at_ms: None,
        error: None,
        values_json: "{}".to_string(),
        inputs_json: None,
        output: None,
        outputs: Vec::new(),
        provenance_crate: false,
        provenance_document_id: None,
        provenance_status: None,
        last_event_seq: 0,
        local_only: false,
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 0,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        started_at_ms: None,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    }
}

/// What the row tells, by its text.
fn told(old: &OldNode, name: &str, key: &[u8], value: &[u8]) -> Vec<(&'static str, bool)> {
    let told = tell_row(old, name, key, value).unwrap().into_iter();
    told.map(|told| (told.what, told.stops)).collect()
}

/// Runs the step of the keyspace `name` for a node of the later release.
fn step(folder: &OldFolder, name: &str) -> NodeRows {
    let old = open_later(folder);
    let database = Database::memory();
    let mut run = Run::new(&old, NewRows::stored(database.clone()));
    let Some(Kind::Step(step)) = kind_in(Release::Alpha232, name) else {
        panic!("{name} has no step");
    };
    step(&mut run, name).unwrap();
    let odd: Vec<_> = run
        .counts
        .iter()
        .filter_map(|count| count.problem())
        .collect();
    assert_eq!(odd, Vec::<String>::new());
    run.new.finish().unwrap();
    database_rows(&database)
}

#[test]
fn open_runs_stop() {
    let folder = OldFolder::new(named_kind(), 1);
    let old = open_later(&folder);
    let name = names::WORKFLOW_RUN_KEYSPACE;
    for state in RunState::ALL {
        let is_open = matches!(
            state,
            RunState::Queued | RunState::Planning | RunState::Running | RunState::Cancelling
        );
        let mut own = workflow_run(old.node, state).to_bytes().unwrap();
        let expected = match is_open {
            true => (OPEN_RUNS, true),
            false => (AGAIN_RUNS, false),
        };
        // The old record lacks the last two fields, and before the first step the one before too.
        for _ in 0..4 {
            assert_eq!(told(&old, name, b"", &own), [expected]);
            own.pop();
        }
        // The node of a copied run stops itself.
        let other = workflow_run(node(8), state).to_bytes().unwrap();
        assert_eq!(told(&old, name, b"", &other), [(AGAIN_RUNS, false)]);
    }
    assert!(tell_row(&old, name, b"", b"odd").is_err());
    assert!(tell_row(&old, names::NFS_STATE_KEYSPACE, &[CLOSE_TAG, 1], b"odd").is_err());
}

/// Nobody noted the storage rules of what an old run had read. So no other run takes over a step of
/// it: the engine skips the steps of a resumed run only if both share a cache.
#[test]
fn old_runs_restart() {
    let folder = OldFolder::new(named_kind(), 1);
    mark_later(&folder);
    let mut run = workflow_run(node(8), RunState::Succeeded);
    let version = VersionedObjectArn::new(run.realm_id, node(8), "in", "link", run.run_id);
    let captured = |link| PrecapturedInput {
        pin_node_id: node(8),
        pin_bucket: "in".to_string(),
        pin_key: "link".to_string(),
        pin_version_id: run.run_id,
        resolved: InputSelection {
            source: InputSource::S3 {
                bucket: "in".to_string(),
                key: "file".to_string(),
                version_id: None,
            },
            source_node_id: Some(node(8)),
            dest_key: "file".to_string(),
            mode: InputMode::Snapshot,
            container_path: None,
            name: None,
            description: None,
        },
        captured: CapturedInput {
            destination_key: "file".to_string(),
            source_node_id: node(8),
            version_id: run.run_id,
            content: InputContent::Blake3([1; 32]),
            bytes: 1,
            policies: Vec::new(),
            source_group_id: GROUP,
            public: false,
            link,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: true,
            grant: None,
        },
    };
    let inputs = [None, Some(version.unwrap())].map(captured);
    run.captured_remote = inputs.to_vec();
    let main = open_database(&folder.from);
    let (key, bytes) = (run_key(run.run_id), run.to_bytes().unwrap());
    let (runs, logs) = (names::WORKFLOW_RUN_KEYSPACE, names::RUN_LOG_KEYSPACE);
    insert(&main, runs, &key, &bytes[..bytes.len() - 2]);
    // The saved results are left out, also one that waits for the end of its step.
    let head = head_key(run.run_id);
    insert(&main, logs, &head, b"any form");
    insert(&main, logs, &waiting_key(run.run_id, 1, 1, 1), b"result");
    insert(&main, names::WORKFLOW_CACHE_KEYSPACE, b"step", b"result");
    drop(main);
    let output = folder.run(false).unwrap();
    assert_eq!(output.problems, Vec::<String>::new());
    for what in [AGAIN_RUNS, OLD_RESULTS] {
        let is_told = |note: &String| note.starts_with(&format!("1 {what}"));
        assert!(output.notes.iter().any(is_told), "{:?}", output.notes);
    }
    let mut rows = node_rows(&folder.to);
    let spaces = [runs, logs, names::WORKFLOW_CACHE_KEYSPACE];
    rows.retain(|(name, _), _| spaces.contains(&name.as_str()));
    run.cache_scope = CacheScope::Run;
    run.captured_remote.truncate(1);
    assert_eq!((&run.storage_rules, &run.task_bucket), (&Vec::new(), &None));
    let expected = [
        (runs, key, run.to_bytes().unwrap()),
        (logs, head, b"any form".to_vec()),
    ];
    let expected = expected.map(|(name, key, value)| ((name.to_string(), key.to_vec()), value));
    assert_eq!(rows, NodeRows::from(expected));
}

#[test]
fn stops_are_named() {
    let folder = OldFolder::new(named_kind(), 1);
    mark_later(&folder);
    let run = workflow_run(folder.open().node, RunState::Running);
    let main = open_database(&folder.from);
    let (id, mut bytes) = (run.run_id.to_bytes(), run.to_bytes().unwrap());
    bytes.truncate(bytes.len() - 2);
    insert(&main, names::WORKFLOW_RUN_KEYSPACE, &id, &bytes);
    insert(&main, names::APPLIED_SYNC_KEYSPACE, &[1; 16], b"any form");
    insert(&main, names::NFS_STATE_KEYSPACE, &[STAGE_TAG, 1], b"");
    drop(main);

    for dry_run in [true, false] {
        let problems = folder.run(dry_run).unwrap().problems;
        assert_eq!(problems.len(), 3, "{problems:?}");
        for (what, id) in [
            (OPEN_RUNS, run.run_id.to_string()),
            (OPEN_FOLLOWS, hex::encode([1; 16])),
            (OPEN_WRITES, hex::encode([STAGE_TAG, 1])),
        ] {
            let mut problems = problems.iter();
            let named = |problem: &&String| problem.starts_with(&format!("1 {what}: {id}."));
            assert!(problems.any(|problem| named(&problem)), "{what}");
        }
        assert!(!folder.to.exists());
    }
}

/// The matcher of this release skips and deletes a finished run without its companion row.
#[test]
fn unseen_runs_stop() {
    let folder = OldFolder::new(named_kind(), 1);
    let ids = (Ulid::from_parts(8, 8), Ulid::from_parts(7, 7));
    let path = "g/one/workflows".to_string();
    let event = SourceEvent::run_finished((GROUP, path), ids, "succeeded", user(), 5);
    let name = names::EVENT_JOURNAL_KEYSPACE;
    let rows = journal_entries(&event).unwrap();
    let pending = rows.iter().find(|(_, key, _)| key[0] == AUTO_PENDING_ROW);
    let (_, key, value) = pending.unwrap();
    let old = open_later(&folder);
    let found = tell_row(&old, name, key, value).unwrap();
    assert_eq!(
        (found[0].what, &found[0].id),
        (UNSEEN_RUNS, &ids.1.to_string())
    );
    // Nobody waits for the kept row of the same event, or for another kind of event.
    let kept = journal_key(JOURNAL_ROW, 5, Ulid::from_parts(5, 5));
    assert_eq!(told(&old, name, &kept, value), []);
    let kind = SourceKind::DataUploaded;
    let upload = SourceEvent { kind, ..event }.to_bytes().unwrap();
    assert_eq!(told(&old, name, key, &upload), []);
    drop(old);
    insert(
        &open_database(&folder.from),
        name,
        &finished_run_key(key),
        b"",
    );
    assert_eq!(told(&open_later(&folder), name, key, value), []);
}

#[test]
fn lone_ends_stop() {
    let folder = OldFolder::new(named_kind(), 1);
    let old = open_later(&folder);
    let mut config = old.config().unwrap().clone();
    let name = names::REALM_CONFIG_KEYSPACE;
    let told_of = |config: &RealmConfigDocument| {
        told(&old, name, b"", &postcard::to_allocvec(config).unwrap())
    };
    assert!(!config.revoked_tokens.is_empty());
    assert_eq!(told_of(&config), []);
    // An end that is over already says nothing.
    config.revoked_tokens.push(TokenRevocation {
        token_hash: "f".repeat(64),
        expires_at: config.revocation_floor - 1,
    });
    assert_eq!(told_of(&config), []);
    config.revoked_tokens.last_mut().unwrap().expires_at += 100;
    assert_eq!(told_of(&config), [(LONE_ENDS, true)]);
    config.revoked_tokens.pop();
    config.revoked_tokens[0].expires_at += 1;
    assert_eq!(told_of(&config), [(LONE_ENDS, true)]);
}

fn work(kind: WorkKind, state: WorkState, notified: bool, cancel: bool) -> WorkRow {
    WorkRow {
        account: user(),
        work_id: Ulid::from_parts(9, u128::from(notified) + 2 * u128::from(cancel)),
        kind,
        source: None,
        target: None,
        digest: [1; 32],
        binding: Binding {
            digest: "digest".to_string(),
            revision: 1,
            recipe: None,
        },
        context: None,
        run_id: Ulid::from_parts(3, 3),
        version_id: None,
        job: None,
        state,
        boundary: None,
        summary: None,
        notified,
        cancel,
        created_ms: 1,
        settled_ms: None,
    }
}

/// Every pass over the work of plugins reads these marks alone.
#[test]
fn open_work_marked() {
    let folder = OldFolder::new(named_kind(), 1);
    let install = Ulid::from_parts(4, 4);
    let main = open_database(&folder.from);
    let mut expected = NodeRows::new();
    let name = names::PLUGIN_WORK_KEYSPACE;
    for (number, state, notified, cancel, is_open) in [
        (1, WorkState::Dispatched, false, false, true),
        (2, WorkState::Settled, false, false, true),
        (3, WorkState::Settled, true, true, true),
        (4, WorkState::Settled, true, false, false),
    ] {
        let mut row = work(WorkKind::Copy, state, notified, cancel);
        row.work_id = Ulid::from_parts(9, number);
        let identity = Identity::Call {
            run_id: row.run_id,
            ordinal: number as u32,
        };
        let key = row_key(install, &identity).unwrap();
        let value = postcard::to_allocvec(&row).unwrap();
        insert(&main, name, &key, &value);
        if is_open {
            let mark = open_key(install, row.work_id);
            expected.insert((name.to_string(), mark), key.clone());
        }
        expected.insert((name.to_string(), key), value);
    }
    // A row of another kind is no work.
    insert(&main, name, b"tother", b"facts");
    expected.insert((name.to_string(), b"tother".to_vec()), b"facts".to_vec());
    drop(main);
    assert_eq!(step(&folder, name), expected);
}

fn dataset_spec(public: bool) -> Spec {
    let kind = StageKind::Dataset {
        from_stage: "count".to_string(),
        metadata_path: "results".to_string(),
        name_template: "Results".to_string(),
        description: String::new(),
        license: None,
        public,
    };
    Spec {
        stages: vec![Stage {
            name: "publish".to_string(),
            needs: None,
            when: Default::default(),
            kind,
        }],
        ..Spec::default()
    }
}

/// The old release stored the wish for a public dataset and made a private one.
#[test]
fn datasets_stay_private() {
    let automation = |public, pending: Option<bool>| Automation {
        automation_id: Ulid::from_parts(5, 5),
        group_id: GROUP,
        name: "publish".to_string(),
        description: String::new(),
        host_node: node(1),
        lifecycle: Lifecycle::Active,
        pause_reason: None,
        spec: dataset_spec(public),
        pending: pending.map(|public| PendingChange {
            spec: dataset_spec(public),
            requested_by: user(),
            requested_at_ms: 1,
        }),
        account: None,
        role_id: None,
        approved_by: None,
        approved_at_ms: None,
        created_by: user(),
        created_at_ms: 1,
        updated_at_ms: 1,
        revision: 3,
        identity_synced_revision: 3,
        workflow_id: None,
    };
    let firing = |public| {
        let ids = (Ulid::from_parts(6, 6), Ulid::from_parts(5, 5));
        let trigger = TriggerPayload::Schedule { at_ms: 1 };
        Firing::new(ids.0, ids.1, GROUP, 3, &dataset_spec(public), trigger, 1)
    };
    let id = Ulid::from_parts(5, 5);
    let (records, runs) = (names::AUTOMATIONS_KEYSPACE, names::AUTOMATION_RUNS_KEYSPACE);
    let firing_row = firing_key(id, Ulid::from_parts(6, 6));
    for (name, key, value, private) in [
        (
            records,
            record_key(id),
            automation(true, None),
            automation(false, None),
        ),
        (
            records,
            record_key(id),
            automation(false, Some(true)),
            automation(false, Some(false)),
        ),
    ]
    .map(|(name, key, one, other)| (name, key, one.to_bytes(), other.to_bytes()))
    .into_iter()
    .chain([(
        runs,
        firing_row,
        firing(true).to_bytes(),
        firing(false).to_bytes(),
    )]) {
        let folder = OldFolder::new(named_kind(), 1);
        let (value, private) = (value.unwrap(), private.unwrap());
        insert(&open_database(&folder.from), name, &key, &value);
        let row = (name.to_string(), key.to_vec());
        assert_eq!(
            step(&folder, name),
            NodeRows::from([(row.clone(), private.clone())])
        );
        let old = open_later(&folder);
        assert_eq!(told(&old, name, &key, &value), [(HIDDEN_DATASETS, false)]);
        assert_eq!(told(&old, name, &key, &private), []);
    }
}

// A sync of all names with one beginning takes less now, which nobody would see.
#[test]
fn named_syncs_told() {
    let (realm_id, node) = (
        RealmId::from_bytes([1; 32]),
        iroh::SecretKey::from_bytes(&[2; 32]).public(),
    );
    let arn = |prefix: &str| ArunaArn::s3_object_prefix(realm_id, node, "bucket", prefix).unwrap();
    let mut sync = SyncRelationship {
        id: Ulid::from_bytes([1; 16]),
        source: arn("reads/"),
        target: arn("copy/"),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: UserId::local(Ulid::from_bytes([4; 16]), realm_id),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: Default::default(),
    };
    for number in [1, 7] {
        let old = OldFolder::new(named_kind(), number);
        let old = old.open();
        for (prefix, expected) in [("reads/", vec![]), ("sample_", vec![(NAMED_SYNCS, false)])] {
            sync.source = arn(prefix);
            let value = sync.to_bytes().unwrap();
            assert_eq!(
                told(&old, names::RELATIONSHIP_OUT_KEYSPACE, b"key", &value),
                expected
            );
        }
    }
}

/// The old release takes any value for yes or no. This one refuses each request instead, and nobody
/// could change such a rule any more.
#[test]
fn strict_rules_stop() {
    let write = "permission == 'write'";
    let upload = "operation == 's3.PutObject'";
    let public = "body && body.public == true";
    let rules = [
        (None, "user == '' || anonymous", None),
        (Some("operation == 'rest'"), write, None),
        (None, "params['versionId'] == 'x' && !(user == '')", None),
        (None, "user ==", Some((STRICT_RULES, true))),
        (None, "!user", Some((STRICT_RULES, true))),
        (
            None,
            "body && body.public == true",
            Some((STRICT_RULES, true)),
        ),
        (
            None,
            "path.endsWith('/admin/config') && !user",
            Some((STRICT_RULES, true)),
        ),
        (
            Some("headers['x-test'] || anonymous"),
            write,
            Some((STRICT_RULES, true)),
        ),
        (Some("!anonymous"), public, Some((STRICT_RULES, true))),
        (Some("anonymous"), public, Some((DOUBTED_RULES, false))),
        // Nobody could look at the rules any more to correct them.
        (
            Some("permission == 'read'"),
            "!user",
            Some((STRICT_RULES, true)),
        ),
        (
            Some(upload),
            "!params['versionId']",
            Some((DOUBTED_RULES, false)),
        ),
        (
            Some(upload),
            "!{'s3.PutObject': true}[operation]",
            Some((DOUBTED_RULES, false)),
        ),
    ];
    let name = names::DOCUMENT_STATE_KEYSPACE;
    for number in [1, 7] {
        let folder = OldFolder::new(named_kind(), number);
        let states = node_rows(&folder.from).into_iter();
        let states = states.filter(|((space, _), _)| space == name);
        let states: Vec<_> = states
            .map(|((_, key), value)| (key, decode::<AdminDocumentState>(&value).unwrap()))
            .collect();
        for path in [GROUP_POLICIES_PATH, CONFIG_POLICIES_PATH] {
            let is_group = path == GROUP_POLICIES_PATH;
            let (key, mut state) = states
                .iter()
                .find(|(_, state)| match state.target {
                    AdminDocumentTarget::Group { .. } => is_group,
                    AdminDocumentTarget::RealmConfig { .. } => !is_group,
                    _ => false,
                })
                .unwrap()
                .clone();
            let mut version = state.user_subject_ids.values().next().unwrap().clone();
            let mut with_rule = |when: Option<&str>, expression: &str, enabled| {
                let rule = RequestPolicy {
                    policy_id: Ulid::from_parts(6, 6),
                    name: "no guests".to_string(),
                    kind: PolicyKind::Deny,
                    when: when.map(str::to_string),
                    expression: expression.to_string(),
                    enabled,
                };
                version.value = Some(serde_json::to_string(&[rule]).unwrap());
                (state.user_subject_ids).insert(path.to_string(), version.clone());
                postcard::to_allocvec(&state).unwrap()
            };
            let old = folder.open();
            for (when, expression, expected) in rules {
                for enabled in [true, false] {
                    let told = told(&old, name, &key, &with_rule(when, expression, enabled));
                    let mut told = told.into_iter();
                    let told = told.find(|(what, _)| [STRICT_RULES, DOUBTED_RULES].contains(what));
                    // Of a rule that is switched off only the form counts.
                    let expected = expected.filter(|_| enabled || expression == "user ==");
                    assert_eq!(told, expected, "{expression}");
                }
            }
            drop(old);
            let main = open_database(&folder.from);
            insert(&main, name, &key, &with_rule(None, "!user", true));
            drop(main);
            let problems = folder.run(true).unwrap().problems;
            let place = if is_group {
                "`no guests` of group "
            } else {
                "`no guests` of the realm"
            };
            assert!(
                problems
                    .iter()
                    .any(|problem| problem.contains(STRICT_RULES) && problem.contains(place)),
                "{problems:?}"
            );
            let main = open_database(&folder.from);
            let doubted = with_rule(Some(upload), "!params['versionId']", true);
            insert(&main, name, &key, &doubted);
        }
        // The report names both, the rule of the group and that of the realm.
        let output = folder.run(true).unwrap();
        assert_eq!(output.problems, Vec::<String>::new());
        let mut notes = output
            .notes
            .iter()
            .filter(|note| note.contains(DOUBTED_RULES));
        let note = notes.next().unwrap();
        assert!(
            note.contains("` of group ") && note.contains("` of the realm"),
            "{note}"
        );
    }
}

/// The old release skipped an empty entry of a schedule. This one never starts such an import.
#[test]
fn odd_schedules_told() {
    let mut import = BackendImport {
        import_id: Ulid::from_parts(5, 5),
        group_id: GROUP,
        backend_id: Ulid::from_parts(6, 6),
        backend_prefix: "runs/".to_string(),
        bucket: "reads".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: user(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: String::new(),
    };
    for number in [1, 7] {
        let folder = OldFolder::new(named_kind(), number);
        let old = folder.open();
        for (schedule, expected) in [
            (None, vec![]),
            (Some("0 3,15 * * MON-FRI"), vec![]),
            (Some("0 3,15, * * *"), vec![(ODD_SCHEDULES, false)]),
        ] {
            import.schedule = schedule.map(str::to_string);
            let value = postcard::to_allocvec(&import).unwrap();
            let name = names::BACKEND_IMPORT_KEYSPACE;
            assert_eq!(told(&old, name, &import.key(), &value), expected);
        }
    }
}

/// The first row of the keyspace `name` on the packed node.
fn first_row(folder: &OldFolder, name: &str) -> (Vec<u8>, Vec<u8>) {
    let rows = node_rows(&folder.from).into_iter();
    let mut rows = rows.filter(|((space, _), _)| space == name);
    let ((_, key), value) = rows.next().unwrap();
    (key, value)
}

fn first_job(folder: &OldFolder) -> JobRecord {
    decode(&first_row(folder, names::JOB_KEYSPACE).1).unwrap()
}

fn execution() -> ExecutionSpec {
    ExecutionSpec {
        group_id: GROUP,
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        backend: None,
        target_node_id: None,
        table_job: None,
    }
}

/// The first program deletes these jobs with their history and the receipts of their commits.
#[test]
fn compute_losses_told() {
    let folder = OldFolder::new(named_kind(), 1);
    let mut job = first_job(&folder);
    let key = job_record_key(job.job_id);
    let (commit, for_job) = (names::JOB_COMMIT_KEYSPACE, job.job_id);
    let mut store = |payload, state| {
        (job.payload, job.state) = (payload, state);
        let value = job.to_bytes().unwrap();
        insert(
            &open_database(&folder.from),
            names::JOB_KEYSPACE,
            &key,
            &value,
        );
        value
    };
    let copy = store(JobPayload::WriteRunCrate { for_job }, JobState::Queued);
    let old = open_later(&folder);
    assert_eq!(told(&old, names::JOB_KEYSPACE, &key, &copy), []);
    assert_eq!(told(&old, commit, &key, b""), []);
    drop(old);
    let running = store(JobPayload::Execution(execution()), JobState::Running);
    let old = open_later(&folder);
    assert_eq!(
        told(&old, names::JOB_KEYSPACE, &key, &running),
        [(OPEN_JOBS, false)]
    );
    assert_eq!(told(&old, commit, &key, b""), [(OLD_RECEIPTS, false)]);
    drop(old);
    let ended = store(JobPayload::Execution(execution()), JobState::Failed);
    let old = open_later(&folder);
    assert_eq!(told(&old, names::JOB_KEYSPACE, &key, &ended), []);
    // The description comes first among the records of a job, and only that names it.
    let family = |variant: u32| {
        let head = (RealmId([3; 32]), variant, SubmissionId([4; 32]), job.job_id);
        let head = postcard::to_allocvec(&head).unwrap();
        told(&old, names::FAMILY_RECORD_KEYSPACE, b"", &head)
    };
    assert_eq!(family(0), [(OLD_JOBS, false)]);
    assert_eq!(family(1), []);
    let mut task = work(WorkKind::Recipe, WorkState::Dispatched, false, false);
    let name = names::PLUGIN_WORK_KEYSPACE;
    let told_of = |task: &WorkRow| {
        told(
            &old,
            name,
            &[WORK_ROW],
            &postcard::to_allocvec(task).unwrap(),
        )
    };
    assert_eq!(told_of(&task), [(OLD_TASKS, false)]);
    task.state = WorkState::Settled;
    assert_eq!(told_of(&task), []);
}

fn plugin_install(install_id: Ulid) -> PluginInstall {
    PluginInstall {
        install_id,
        group_id: GROUP,
        plugin: "copier".to_string(),
        version: "1.0.0".to_string(),
        digest: "digest".to_string(),
        state: InstallState::Active,
        paused: false,
        settings: "{}".to_string(),
        grants: Default::default(),
        account: user(),
        role_id: Ulid::from_parts(1, 9),
        receiver: node(1),
        granted_by: user(),
        request: String::new(),
        revision: 4,
        active_since_ms: None,
        failed: None,
        prerequisites: Vec::new(),
        activated_by: None,
        widened: None,
        secrets: Default::default(),
        requested_by: None,
        requested_at_ms: None,
    }
}

/// What the new release reads in another way than the old one, though the row stays the same.
#[test]
fn other_meanings_told() {
    let folder = OldFolder::new(named_kind(), 1);
    let (key, link) = first_row(&folder, names::SHARE_LINK_KEYSPACE);
    let known = open_later(&folder).open_sealed(names::SHARE_LINK_KEYSPACE, &key, &link);
    let known = read_link(&known.unwrap()).unwrap();
    let (user_key, value) = first_row(&folder, names::USER_KEYSPACE);
    for (cutoff, is_ended) in [(known.created_at, false), (known.created_at + 1, true)] {
        cut_off(
            &folder,
            known.created_by,
            cutoff,
            user_cutoff_expiry(cutoff),
        );
        let old = open_later(&folder);
        let expected = is_ended.then_some((ENDED_LINKS, false));
        let found = told(&old, names::SHARE_LINK_KEYSPACE, &key, &link);
        assert_eq!(found, Vec::from_iter(expected));
    }

    let mut merged: User = decode(&value).unwrap();
    let install = Ulid::from_parts(4, 4);
    let mut config = folder.open().config().unwrap().clone();
    config.installs.push(plugin_install(install));
    let row = postcard::to_allocvec(&config).unwrap();
    let main = open_database(&folder.from);
    insert(
        &main,
        names::REALM_CONFIG_KEYSPACE,
        config.realm_id.as_bytes(),
        &row,
    );
    drop(main);
    let old = open_later(&folder);
    assert_eq!(told(&old, names::USER_KEYSPACE, &user_key, &value), []);
    let into = (MERGED_INTO_ATTRIBUTE.to_string(), user().to_string());
    merged.attributes.extend([into]);
    let row = postcard::to_allocvec(&merged).unwrap();
    assert_eq!(
        told(&old, names::USER_KEYSPACE, &user_key, &row),
        [(MERGED_USERS, false)]
    );

    let replay_key = [&[REPLAY_ROW][..], &install.to_bytes()].concat();
    for (revision, expected) in [(4, None), (3, Some((OLD_REPLAYS, false)))] {
        let next = CoverageRow {
            revision,
            ..CoverageRow::default()
        };
        let replay = ReplayRow {
            group_id: GROUP,
            account: user(),
            next,
            old: Default::default(),
            after: Vec::new(),
            until: Vec::new(),
        };
        let row = postcard::to_allocvec(&replay).unwrap();
        let found = told(&old, names::PLUGIN_REPLAYS_KEYSPACE, &replay_key, &row);
        assert_eq!(found, Vec::from_iter(expected));
    }

    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let mut change = EncryptionTransition::new(TransitionKind::Decrypt, None, target, 1, 1);
    for (state, expected) in [
        (TransitionState::Running, Some((OPEN_KEYS, false))),
        (TransitionState::Finished, None),
    ] {
        change.state = state;
        let row = postcard::to_allocvec(&change).unwrap();
        let found = told(&old, names::TRANSITION_KEYSPACE, b"bucket", &row);
        assert_eq!(found, Vec::from_iter(expected));
    }
}

/// What `check` tells of `folder` on its own.
fn checked(folder: &OldFolder) -> String {
    let request = CheckRequest {
        database_path: folder.from.clone(),
        ..CheckRequest::default()
    };
    let mut result = Vec::new();
    Check::read(request).unwrap().write(&mut result).unwrap();
    String::from_utf8(result).unwrap()
}

/// The first steps delete jobs, so what gets lost with them is read before. A run that nobody can
/// read stops the report.
#[test]
fn check_tells_beforehand() {
    let folder = OldFolder::new(named_kind(), 1);
    mark_later(&folder);
    let job = first_job(&folder);
    let head = (RealmId([3; 32]), 0_u32, SubmissionId([4; 32]), job.job_id);
    let mut old = open_later(&folder);
    assert!(
        tell_first(&old)
            .unwrap()
            .iter()
            .all(|told| told.what != OLD_JOBS)
    );
    drop(old);
    insert(
        &open_database(&folder.from),
        names::FAMILY_RECORD_KEYSPACE,
        &[4; 64],
        &postcard::to_allocvec(&head).unwrap(),
    );
    old = open_later(&folder);
    let told = tell_first(&old).unwrap();
    let mut jobs = told.iter().filter(|told| told.what == OLD_JOBS);
    assert_eq!(jobs.next().unwrap().id, job.job_id.to_string());
    old.told_first = Some(told);
    let value = postcard::to_allocvec(&head).unwrap();
    let again = tell_row(&old, names::FAMILY_RECORD_KEYSPACE, &[4; 64], &value);
    assert!(again.unwrap().is_empty(), "nothing is told twice");
    drop(old);

    let folder = OldFolder::new(named_kind(), 1);
    mark_later(&folder);
    let store = |node_id| {
        let run = workflow_run(node_id, RunState::Running);
        let mut row = run.to_bytes().unwrap();
        // The old form lacks the last two fields.
        row.truncate(row.len() - 2);
        let key = run.run_id.to_bytes();
        insert(
            &open_database(&folder.from),
            names::WORKFLOW_RUN_KEYSPACE,
            &key,
            &row,
        );
    };
    store(node(8));
    assert!(!checked(&folder).contains(OPEN_RUNS));
    let own = folder.open().node;
    store(own);
    assert!(checked(&folder).contains(OPEN_RUNS));
    insert(
        &open_database(&folder.from),
        names::WORKFLOW_RUN_KEYSPACE,
        b"odd",
        b"odd",
    );
    let request = CheckRequest {
        database_path: folder.from.clone(),
        ..CheckRequest::default()
    };
    let refused = Check::read(request).err().unwrap().to_string();
    assert!(refused.contains(names::WORKFLOW_RUN_KEYSPACE), "{refused}");
}

/// The notes about what the node has sent point into the old history, and only the later release
/// has them.
#[test]
fn sent_notes_left() {
    let folder = OldFolder::new(named_kind(), 1);
    let note = |key: &[u8], value: &[u8]| {
        let sync = open_database(folder.from.join("document-sync"));
        insert(&sync, "document-sync-published", key, value);
    };
    note(&[1; 64], &[2; 32]);
    note(&[1; 32], &[2; 40]);
    let refused = "2 rows of the keyspace sync/document-sync-published have an unknown form";
    assert!(folder.run(true).unwrap().problems[0].starts_with(refused));
    mark_later(&folder);
    assert_eq!(folder.run(true).unwrap().problems, Vec::<String>::new());
    assert!(!checked(&folder).contains(ODD_HISTORY));
    // The form of this release has the place of the change too.
    note(&[1; 64], &[2; 36]);
    let refused = refused.replace('2', "1");
    assert!(folder.run(true).unwrap().problems[0].starts_with(&refused));
    assert!(checked(&folder).contains(ODD_HISTORY));
}

/// The rows that only the later release has arrive as they are.
#[test]
fn later_rows_arrive() {
    let folder = OldFolder::new(named_kind(), 1);
    mark_later(&folder);
    let main = open_database(&folder.from);
    let later: Vec<_> = (names::KEYSPACE_CATALOG.iter())
        .filter(|name| matches!(kind_in(Release::Alpha159, name), Some(Kind::Absent)))
        .filter(|name| matches!(kind_in(Release::Alpha232, name), Some(Kind::Keep)))
        .collect();
    assert_eq!(later.len(), 49);
    let mut expected = NodeRows::new();
    let empty = OldFolder::new(named_kind(), 6);
    let empty = open_later(&empty);
    let is_known = |name: &str| !matches!(read_row(&empty, name, b"", b""), Ok(false));
    for name in later {
        // Of these the form is known, and an odd row stops the run.
        let value: &[u8] = match *name {
            names::COUNT_QUEUE_KEYSPACE
            | names::LINK_CHANGE_KEYSPACE
            | names::RECEIPT_EXPIRY_KEYSPACE
            | names::TABLE_GROUP_KEYSPACE => b"",
            name if is_known(name) => continue,
            _ => b"any form",
        };
        insert(&main, name, b"key", value);
        expected.insert((name.to_string(), b"key".to_vec()), value.to_vec());
    }
    for name in [
        names::PROVENANCE_SPOOL_KEYSPACE,
        names::LAUNCH_CLOSURE_KEYSPACE,
    ] {
        insert(&main, name, b"key", b"value");
    }
    drop(main);
    assert!(expected.len() > 30, "{}", expected.len());
    let output = folder.run(false).unwrap();
    assert_eq!(output.problems, Vec::<String>::new());
    assert!(
        output
            .notes
            .iter()
            .any(|note| note.starts_with(&format!("2 {LEFT_ROWS}")))
    );
    let rows = node_rows(&folder.to);
    for (row, value) in expected {
        assert_eq!(rows.get(&row), Some(&value), "{}", row.0);
    }
    assert!(
        !rows
            .keys()
            .any(|(name, _)| name == names::PROVENANCE_SPOOL_KEYSPACE)
    );
    insert(
        &open_database(&folder.from),
        names::OWNER_SECRETS_KEYSPACE,
        b"odd",
        b"odd",
    );
    std::fs::remove_dir_all(&folder.to).unwrap();
    assert!(folder.run(true).unwrap().problems[0].contains(names::OWNER_SECRETS_KEYSPACE));
}
