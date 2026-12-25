//! Runs applet upkeep at chosen times over real objects: when files of guests go, and which
//! files, versions and receipts stay.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::applet::expiry::{GuestNote, note_key};
use aruna_core::applet::record::{
    Applet, GuestPolicy, Lifecycle, SubmissionFile, SubmissionReceipt, applet_key, submission_key,
};
use aruna_core::automation::keys::{active_key, firing_key};
use aruna_core::bucket_read::GetBucketError;
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{
    ADMIN_AUDIT_KEYSPACE, APPLETS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, BLOB_HEAD_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::rows::encode;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord, run_key};
use aruna_core::structs::identity::admin_audit::{
    AdminAuditAction, AdminAuditRecord, AuditIndex, audit_prefix,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BlobHeadKey, BlobVersion, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::bucket_metadata::{RELEASE_PREFIX_TAG, RELEASE_TAG};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{
    path_context, read_value, scan_prefix, seed_access, seed_bucket, write_entries,
};
use bytes::Bytes;
use ulid::Ulid;

use super::super::AppletError;
use super::super::change::tests::applet;
use super::super::change::{AppletChange, WriteChangeOperation};
use super::super::identity::identity_ids;
use super::super::record_rows;
use super::super::upkeep::UpkeepOperation;
use super::ExpireGuestsOperation;

const DAY: u64 = 24 * 60 * 60 * 1000;
/// The first pass after the update.
const START: u64 = 100 * DAY;
const REALM: RealmId = RealmId([2; 32]);
const BUCKET: &str = "uploads";

struct Env {
    _dir: tempfile::TempDir,
    context: DriverContext,
    applet: Applet,
    account: UserId,
    member: UserId,
}

impl Env {
    /// An applet whose guests' files go after 30 days, on a node with real object storage.
    async fn new() -> Self {
        let (dir, context) = aruna_test_harness::s3::full_context().await;
        let mut applet = applet();
        applet.host_node = context.net_handle.as_ref().unwrap().node_id();
        let account = identity_ids(&applet, REALM).0;
        applet.account = Some(account);
        let scope = (REALM, applet.group_id, applet.host_node);
        let member = seed_access(&context, scope, "/none").await.user_id;
        seed_bucket(&context, BUCKET, applet.group_id, member, Vec::new()).await;
        let mut env = Self {
            _dir: dir,
            context,
            applet,
            account,
            member,
        };
        env.set_days(30).await;
        env
    }

    async fn set_days(&mut self, days: u32) {
        self.applet.guests = Some(policy(self.member, days));
        self.save().await;
    }

    async fn save(&self) {
        let rows = record_rows(&self.applet).unwrap();
        write_entries(&self.context.storage_handle, rows).await;
    }

    /// Writes `key` as `user` at `at_ms` and answers the version.
    async fn put(&self, key: &str, user: UserId, at_ms: u64) -> Ulid {
        self.put_tagged(key, user, at_ms, ("hello".into(), HashMap::new()))
            .await
    }

    async fn put_tagged(
        &self,
        key: &str,
        user_id: UserId,
        at_ms: u64,
        (body, tags): (String, HashMap<String, String>),
    ) -> Ulid {
        let group_id = self.applet.group_id;
        let put = PutObjectOperation::new(PutObjectConfig {
            user_id,
            group_id,
            realm_id: REALM,
            node_id: self.applet.host_node,
            request: PutObjectInput {
                bucket: BUCKET.into(),
                key: key.into(),
                content_length: Some(body.len() as u64),
                body: Some(BackendStream::once(Bytes::from(body))),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: Some(Ulid::from_parts(at_ms, Ulid::generate().random())),
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        });
        let stored = drive(put.with_metadata(tags), &self.context).await;
        stored.unwrap().version_id
    }

    /// One hand-in below the folder of `pseudonym` with its receipt, naming `files`.
    async fn hand_in(
        &self,
        (pseudonym, guest): (&str, bool),
        at_ms: u64,
        files: &[(&str, Ulid)],
    ) -> (String, Ulid) {
        let key = format!("in/{pseudonym}/{at_ms:013}-submission.json");
        let version_id = self.put(&key, self.account, at_ms).await;
        let mut row = receipt(&self.applet, &key, version_id, at_ms);
        row.pseudonym = pseudonym.into();
        row.guest = guest;
        row.files = (files.iter())
            .map(|(key, version_id)| SubmissionFile {
                name: "reads".into(),
                bucket: BUCKET.into(),
                key: key.to_string(),
                version_id: *version_id,
            })
            .collect();
        store_receipt(&self.context, &row).await;
        (key, version_id)
    }

    async fn pass(&self, now_ms: u64) {
        let upkeep = UpkeepOperation::new((self.applet.host_node, REALM), now_ms);
        drive(upkeep, &self.context).await.unwrap();
    }

    async fn stored(&self, key: &str, version_id: Ulid) -> bool {
        let row = VersionKey::new(BUCKET, key, version_id).to_bytes().unwrap();
        let storage = &self.context.storage_handle;
        let row = read_value(storage, BLOB_VERSIONS_KEYSPACE, row).await;
        row.is_some()
    }

    async fn receipted(&self, version_id: Ulid) -> bool {
        has_receipt(&self.context, &self.applet, version_id).await
    }

    /// Sets the guest policy as a person does, at the present time.
    async fn change(&self, guests: Option<GuestPolicy>) -> Result<Applet, AppletError> {
        let change = AppletChange::Guests(guests);
        let write = WriteChangeOperation::node(self.applet.applet_id, change, self.member);
        drive(write, &self.context).await
    }

    async fn note(&self) -> Option<Value> {
        let key = note_key(self.applet.applet_id).to_vec();
        read_value(&self.context.storage_handle, APPLETS_KEYSPACE, key).await
    }

    /// The applets and file numbers of the audit rows of the group.
    async fn audited(&self) -> Vec<(Ulid, u64)> {
        let prefix = audit_prefix(AuditIndex::Group(self.applet.group_id));
        let storage = &self.context.storage_handle;
        let rows = scan_prefix(storage, ADMIN_AUDIT_KEYSPACE, &prefix).await;
        let rows = rows
            .iter()
            .map(|(_, row)| AdminAuditRecord::from_bytes(row));
        let action = |row: AdminAuditRecord| match row.action {
            AdminAuditAction::GuestFilesDeleted { applet_id, files } => (applet_id, files),
            other => panic!("another action was recorded: {other:?}"),
        };
        rows.map(|row| action(row.unwrap())).collect()
    }

    async fn set_run(&self, state: RunState, input: &str) {
        let run = run(&self.applet, self.member, state, input);
        let row = run.to_bytes().unwrap();
        let entry = (WORKFLOW_RUN_KEYSPACE, run_key(run.run_id), row.into());
        write_entries(&self.context.storage_handle, vec![entry]).await;
    }
}

fn policy(enabled_by: UserId, expiry_days: u32) -> GuestPolicy {
    GuestPolicy {
        enabled_by,
        in_frames: false,
        cpu_cores: 1,
        ram_bytes: 1,
        walltime_ms: 1,
        file_bytes: 1,
        hourly: 1,
        daily: 1,
        expiry_days,
    }
}

fn receipt(applet: &Applet, key: &str, version_id: Ulid, at_ms: u64) -> SubmissionReceipt {
    SubmissionReceipt {
        applet_id: applet.applet_id,
        version_id,
        pseudonym: "ab12".into(),
        guest: true,
        outside_input: true,
        bucket: BUCKET.into(),
        key: key.into(),
        files: Vec::new(),
        created_at_ms: at_ms,
    }
}

async fn store_receipt(context: &DriverContext, row: &SubmissionReceipt) {
    let key = submission_key(row.applet_id, row.version_id);
    let entry = (APPLETS_KEYSPACE, key, row.to_bytes().unwrap().into());
    write_entries(&context.storage_handle, vec![entry]).await;
}

async fn has_receipt(context: &DriverContext, applet: &Applet, version_id: Ulid) -> bool {
    let key = submission_key(applet.applet_id, version_id).to_vec();
    let row = read_value(&context.storage_handle, APPLETS_KEYSPACE, key).await;
    row.is_some()
}

fn run(applet: &Applet, user: UserId, state: RunState, input: &str) -> WorkflowRunRecord {
    let run_id = Ulid::from_bytes([8; 16]);
    let record = serde_json::json!({
        "run_id": run_id, "realm_id": REALM, "group_id": applet.group_id, "workflow_id": run_id,
        "workflow_name": "w", "version": 1, "lineage": run_id, "state": state,
        "node_id": applet.host_node, "created_by": user, "created_at_ms": 1,
        "values_json": "{}", "inputs_json": serde_json::json!({"reads": {"key": input}}).to_string(),
        "outputs": [], "provenance_crate": false, "last_event_seq": 0, "local_only": false,
        "attempts": 0, "steps": [], "cache_scope": aruna_core::structs::execution::workflow_run::CacheScope::Run,
    });
    serde_json::from_value(record).unwrap()
}

// A file of the day the note began stays on day 29 and is gone with its receipt on day 31.
#[tokio::test]
async fn files_go_later() {
    let env = Env::new().await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    env.pass(START).await;
    env.pass(START + 29 * DAY).await;
    assert!(env.stored(&key, version).await && env.receipted(version).await);
    env.pass(START + 31 * DAY).await;
    assert!(!env.stored(&key, version).await, "the file is still stored");
    assert!(!env.receipted(version).await, "its receipt is still stored");
    env.pass(START + 32 * DAY).await;
    assert_eq!(env.audited().await, [(env.applet.applet_id, 1)]);
}

// A file that is older than the days when the note begins stays for all of them.
#[tokio::test]
async fn old_files_wait() {
    let env = Env::new().await;
    let (key, version) = env.hand_in(("ab12", true), START - 60 * DAY, &[]).await;
    env.pass(START).await;
    env.pass(START + 30 * DAY - 1).await;
    assert!(env.stored(&key, version).await);
    env.pass(START + 30 * DAY).await;
    assert!(!env.stored(&key, version).await);
}

// Only what a receipt proves goes: a form can also name a result of a run, a file of a member or
// one that somebody moved there.
#[tokio::test]
async fn other_files_stay() {
    let env = Env::new().await;
    let moved = env.put("in/ab12/reads.fasta", env.account, START).await;
    let result = env.put("in/ab12/runs/out.gff", env.account, START).await;
    let note = env.put("in/ab12/note.txt", env.member, START).await;
    let named = [
        ("in/ab12/reads.fasta", moved),
        ("in/ab12/runs/out.gff", result),
        ("in/ab12/note.txt", note),
    ];
    let (form, form_id) = env.hand_in(("ab12", true), START, &named).await;
    let (visitor, visitor_id) = env.hand_in(("cd34", false), START, &[]).await;
    env.pass(START).await;
    env.pass(START + 400 * DAY).await;
    assert!(!env.stored(&form, form_id).await);
    assert!(!env.receipted(form_id).await);
    assert!(env.stored("in/ab12/reads.fasta", moved).await);
    assert!(env.stored("in/ab12/runs/out.gff", result).await);
    assert!(env.stored("in/ab12/note.txt", note).await);
    assert!(env.stored(&visitor, visitor_id).await && env.receipted(visitor_id).await);
}

// A version that a member wrote over the file stays and is still the current one.
#[tokio::test]
async fn newer_version_stays() {
    let env = Env::new().await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    let newer = env.put(&key, env.member, START + DAY).await;
    env.pass(START).await;
    env.pass(START + 31 * DAY).await;
    assert!(!env.stored(&key, version).await);
    assert!(env.stored(&key, newer).await);
    let head = BlobHeadKey::new(BUCKET, &key).to_bytes().unwrap();
    let head = read_value(&env.context.storage_handle, BLOB_HEAD_KEYSPACE, head).await;
    let head = CurrentVersionPointer::from_bytes(&head.unwrap()).unwrap();
    assert_eq!(head.version_id, newer);
}

// A file that a release pins stays with its receipt, and the pass goes on with the next one.
#[tokio::test]
async fn pinned_file_stays() {
    let env = Env::new().await;
    let (pinned, pinned_id) = env.hand_in(("ab12", true), START, &[]).await;
    let (free, free_id) = env.hand_in(("ab12", true), START + 1, &[]).await;
    let node = env.applet.host_node;
    let arn = VersionedObjectArn::new(REALM, node, BUCKET, &pinned, pinned_id).unwrap();
    let release = serde_json::json!({
        "@graph": [{"@type": "File", "@id": arn.to_w3id(), "name": pinned}]
    });
    let tags = HashMap::from([
        (RELEASE_TAG.to_string(), "1.0".to_string()),
        (RELEASE_PREFIX_TAG.to_string(), "in/".to_string()),
    ]);
    let body = (release.to_string(), tags);
    env.put_tagged("in/release.json", env.member, START, body)
        .await;
    env.pass(START).await;
    env.pass(START + 31 * DAY).await;
    assert!(env.stored(&pinned, pinned_id).await && env.receipted(pinned_id).await);
    assert!(!env.stored(&free, free_id).await && !env.receipted(free_id).await);
}

// A higher number holds from the change on, also when guests are switched off before a pass.
#[tokio::test]
async fn raised_days_hold() {
    let mut env = Env::new().await;
    env.set_days(7).await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    env.pass(START).await;
    for guests in [Some(policy(env.member, 30)), None] {
        env.change(guests).await.unwrap();
    }
    env.pass(START + 29 * DAY).await;
    assert!(env.stored(&key, version).await);
    env.pass(START + 30 * DAY).await;
    assert!(!env.stored(&key, version).await);
}

/// Runs one call of another operation on its own.
#[derive(Debug, PartialEq)]
struct RunCall(Option<IoCall>);

impl Operation for RunCall {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(self.0.take().unwrap()))
    }

    fn next(&mut self, _: IoResult) -> Result<Next<()>, IoError> {
        Ok(Next::Done(()))
    }
}

// A pass that read the rows before a person raised the days leaves the note of that change.
#[tokio::test]
async fn late_pass_yields() {
    let mut env = Env::new().await;
    env.set_days(7).await;
    let record = Value::from(env.applet.to_bytes().unwrap());
    let mut pass = ExpireGuestsOperation::new(&env.applet, REALM, START);
    pass.first().unwrap();
    let rows = IoResult::Values(vec![Some(record), None]);
    let Next::Call(call) = pass.next(rows).unwrap() else {
        panic!("the pass must take the days into the note");
    };
    env.change(Some(policy(env.member, 30))).await.unwrap();
    let noted = env.note().await;
    assert!(noted.is_some());
    drive(RunCall(Some(call)), &env.context).await.unwrap();
    assert_eq!(env.note().await, noted);
}

// A lower number starts its own note; a higher one holds at once.
#[tokio::test]
async fn changed_days_hold() {
    let mut env = Env::new().await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    env.pass(START).await;
    env.set_days(7).await;
    env.pass(START + 10 * DAY).await;
    env.pass(START + 17 * DAY - 1).await;
    assert!(env.stored(&key, version).await);
    env.set_days(60).await;
    env.pass(START + 31 * DAY).await;
    assert!(env.stored(&key, version).await);
    env.set_days(7).await;
    env.pass(START + 40 * DAY).await;
    env.pass(START + 47 * DAY - 1).await;
    assert!(env.stored(&key, version).await);
    env.pass(START + 47 * DAY).await;
    assert!(!env.stored(&key, version).await);
}

// Each delete must still find the record and the note as the pass read them, so a number that is
// raised meanwhile stops it.
#[test]
fn deletes_are_fenced() {
    let mut applet = applet();
    let account = identity_ids(&applet, REALM).0;
    applet.guests = Some(policy(account, 30));
    let mut note = GuestNote::default();
    note.show(30, START);
    let version = Ulid::from_parts(START, 1);
    let hand_in = receipt(&applet, "in/ab12/a", version, START);
    let stored = BlobVersion::deleted(std::time::UNIX_EPOCH, account);
    let record = Value::from(applet.to_bytes().unwrap());
    let rows = vec![Some(record.clone()), Some(encode(&note).unwrap())];
    let page = |rows| IoResult::Page { rows, next: None };
    let key = submission_key(applet.applet_id, version);
    let mut pass = ExpireGuestsOperation::new(&applet, REALM, START + 30 * DAY);
    pass.first().unwrap();
    pass.next(IoResult::Values(rows.clone())).unwrap();
    let receipts = vec![(key, Value::from(hand_in.to_bytes().unwrap()))];
    pass.next(page(receipts)).unwrap();
    // No workflow run and no automation run goes on.
    pass.next(page(Vec::new())).unwrap();
    pass.next(page(Vec::new())).unwrap();
    pass.next(IoResult::Values(Vec::new())).unwrap();
    let info = aruna_test_harness::s3::bucket_info(applet.group_id, account);
    let info = ChildOutcome::new(Ok::<_, GetBucketError>(info));
    pass.next(IoResult::Child(info)).unwrap();
    let version = Some(Value::from(stored.to_bytes().unwrap()));
    let purge = pass.next(IoResult::Values(vec![version])).unwrap();
    let id = applet.applet_id;
    let keys = [applet_key(id), note_key(id)].into_iter().zip(rows);
    let fences: Vec<_> = keys
        .map(|(key, row)| (APPLETS_KEYSPACE, key, row))
        .collect();
    assert!(format!("{purge:?}").contains(&format!("fences: {fences:?}")));
}

// The note is stored, so a restart between two passes does not begin the days again.
#[tokio::test]
async fn restart_keeps_note() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let mut applet = applet();
    applet.guests = Some(policy(applet.created_by, 30));
    let version = Ulid::from_parts(START, 1);
    let local = (applet.host_node, REALM);
    for (day, kept) in [(0, true), (29, true), (30, false)] {
        let context = path_context(root);
        if day == 0 {
            write_entries(&context.storage_handle, record_rows(&applet).unwrap()).await;
            store_receipt(&context, &receipt(&applet, "in/ab12/a", version, START)).await;
        }
        let upkeep = UpkeepOperation::new(local, START + day * DAY);
        drive(upkeep, &context).await.unwrap();
        let found = has_receipt(&context, &applet, version).await;
        assert_eq!(found, kept, "day {day}");
    }
}

// An unfinished run that names a file of the guest keeps it until the run has ended.
#[tokio::test]
async fn running_work_keeps() {
    let env = Env::new().await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    let (other, other_id) = env.hand_in(("ef56", true), START, &[]).await;
    env.set_run(RunState::Running, &key).await;
    env.pass(START).await;
    env.pass(START + 31 * DAY).await;
    assert!(env.stored(&key, version).await && env.receipted(version).await);
    assert!(!env.stored(&other, other_id).await);
    // Between two stages only the automation run names the file.
    env.set_run(RunState::Succeeded, &key).await;
    let id = env.applet.applet_id;
    let row = |value: Vec<u8>| (AUTOMATION_RUNS_KEYSPACE, active_key(id), value.into());
    let firing = (
        AUTOMATION_RUNS_KEYSPACE,
        firing_key(id, id),
        key.clone().into_bytes().into(),
    );
    let rows = vec![row(id.to_bytes().to_vec()), firing];
    write_entries(&env.context.storage_handle, rows).await;
    env.pass(START + 31 * DAY).await;
    assert!(env.stored(&key, version).await);
    write_entries(&env.context.storage_handle, vec![row(Vec::new())]).await;
    env.pass(START + 31 * DAY).await;
    assert!(!env.stored(&key, version).await);
}

// A run that ended without a known result does not keep the files for good. A clock behind the
// creation of the applet starts no note, neither in a pass nor by a change.
#[tokio::test]
async fn wrong_clock_waits() {
    let mut env = Env::new().await;
    env.applet.created_at_ms = START;
    env.save().await;
    let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
    env.set_run(RunState::Unknown, &key).await;
    env.pass(START - 1).await;
    env.pass(START + 31 * DAY).await;
    assert!(env.stored(&key, version).await);
    env.pass(START + 62 * DAY).await;
    assert!(!env.stored(&key, version).await);
    env.applet.created_at_ms = u64::MAX;
    env.save().await;
    let refused = env.change(None).await;
    assert!(matches!(refused, Err(AppletError::Unavailable(_))));
}

// The last number goes on for a paused applet without guests; one that is taken down keeps all.
#[tokio::test]
async fn last_days_hold() {
    for (lifecycle, kept) in [(Lifecycle::Paused, false), (Lifecycle::TakenDown, true)] {
        let mut env = Env::new().await;
        let (key, version) = env.hand_in(("ab12", true), START, &[]).await;
        env.pass(START).await;
        env.applet.guests = None;
        env.applet.account = None;
        env.applet.lifecycle = lifecycle;
        env.save().await;
        env.pass(START + 31 * DAY).await;
        assert_eq!(env.stored(&key, version).await, kept, "{lifecycle:?}");
    }
}
