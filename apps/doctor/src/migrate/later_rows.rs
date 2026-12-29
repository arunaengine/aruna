//! Handles the rows that release 3.0.0-alpha.232 has beyond the earlier one, and tells what they mean
//! for the operator: work that nothing could finish afterwards, and what gets lost.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::earlier_rows::read_link;
use super::release::{Release, revoked_ends};
use super::rows::{Fate, OldNode, RowError, Run, decode};
use crate::backup::holds_checkpoint;
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::auth::{revocation_live, user_cutoff_hash};
use aruna_core::automation::firing::Firing;
use aruna_core::automation::keys::{FIRING_ROW, RECORD_ROW};
use aruna_core::automation::record::{Automation, Spec, StageKind};
use aruna_core::id::NodeId;
use aruna_core::install_work::{SendBoundary, WORK_ROW, WorkKind, WorkRow, WorkState, open_key};
use aruna_core::keyspaces as names;
use aruna_core::plugin_runs::{AUTO_PENDING_ROW, SourceKind, finished_run_key};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::request_policy::{CompiledPolicySet, PolicyRequest, RequestPolicy};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::execution::job::family::SubmissionId;
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::workflow_run::{CacheScope, RunState, WorkflowRunRecord};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::backend_import::BackendImport;
use aruna_core::structs::storage::transition::{EncryptionTransition, TransitionState};
use aruna_core::structs::storage::vfs::{CLOSE_TAG, PendingCloseRecord, VfsRecord};
use aruna_core::structs::sync_relationship::SyncRelationship;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::MERGED_INTO_ATTRIBUTE;
use aruna_ops_data::s3::imports::cron::parse_schedule;
use aruna_ops_work::plugins::replay::{REPLAY_ROW, ReplayRow};
use commonstorage::backup::BackupError;
use ulid::Ulid;

/// What stops the migration, since the new release would repeat it, publish it or forget it.
pub(super) const OPEN_RUNS: &str =
    "workflow runs have not ended, and the new release would start them and their steps again";
pub(super) const OPEN_FOLLOWS: &str = "received changes still wait for what follows from them";
pub(super) const UNSEEN_RUNS: &str = "finished workflow runs were not looked at by automations yet";
pub(super) const OPEN_WRITES: &str =
    "files are half written through a file server, and the new release would publish them";
pub(super) const LONE_ENDS: &str =
    "revoked tokens stand in the settings of the realm but not in their recorded state";
pub(super) const STRICT_RULES: &str = "access rules fail in the new release, mostly since they take a text, a list or an empty value for \
     yes or no. It would refuse every request they apply to, also those that show or change the \
     rules. Compare the value, as in `user == ''`";

/// What gets lost or gets another meaning.
pub(super) const OLD_JOBS: &str = "compute jobs lose their history, and their ids answer `pruned`";
pub(super) const OPEN_JOBS: &str = "compute jobs have not ended and never will";
pub(super) const OLD_TASKS: &str = "compute tasks of plugins end with an unknown result";
pub(super) const OLD_RECEIPTS: &str =
    "receipts of table commits go with their compute jobs. The tables stay";
pub(super) const OLD_REPLAYS: &str =
    "plugins had begun to go through earlier events for rights they do not have any more";
pub(super) const HIDDEN_DATASETS: &str = "automations and their runs asked for public datasets, which the old release made private. They \
     ask for private ones now";
pub(super) const ENDED_LINKS: &str =
    "share links end, since their makers had all their logins ended after they made them";
pub(super) const EARLY_CUTS: &str = "accounts had their logins ended, perhaps before release 3.0.0-alpha.230. That end is read a week \
     too early, as the old release does";
pub(super) const MERGED_USERS: &str =
    "accounts were merged into another one. The person reaches the bucket keys of both now";
pub(super) const OPEN_KEYS: &str =
    "changes of the encryption of buckets have not ended. The node opens their keys at its start";
pub(super) const AGAIN_RUNS: &str = "workflow runs are taken over. A resumed one starts all its steps again, since nobody noted the \
     storage rules of the files it had read";
pub(super) const OLD_RESULTS: &str = "saved results of workflow steps are left out, since nobody noted the storage rules of the files \
     they come from. Such steps run once more";
pub(super) const NAMED_SYNCS: &str = "syncs name their source without a slash at its end. They take only the file or folder of exactly \
     that name now, and no other names that begin with it";
pub(super) const ODD_SCHEDULES: &str = "imports of linked storage have a schedule that the new release cannot read. They do not start by \
     themselves until somebody corrects it";
pub(super) const DOUBTED_RULES: &str = "access rules seem to take a text, a list or an empty value for yes or no. The new release refuses the \
     requests for which that is so. Compare the value, as in `user == ''`";
pub(super) const LEFT_ROWS: &str = "rows about the old history or a stopped download are left out";

/// What somebody has to correct, so the report names all of them.
const TO_CORRECT: [&str; 3] = [NAMED_SYNCS, ODD_SCHEDULES, DOUBTED_RULES];

/// The keyspaces whose rows the first steps delete or change after they told something.
const FIRST_TOLD: [&str; 4] = [
    names::FAMILY_RECORD_KEYSPACE,
    names::JOB_KEYSPACE,
    names::JOB_COMMIT_KEYSPACE,
    names::PLUGIN_WORK_KEYSPACE,
];

/// What one row means for the operator.
#[derive(Clone, Debug)]
pub(super) struct Told {
    pub(super) what: &'static str,
    /// Whether the old release has to solve it first.
    pub(super) stops: bool,
    /// What the row is about, as an operator can look it up.
    pub(super) id: String,
}

/// What the row `key` of the keyspace `name` tells the operator, before and after the first steps.
/// Of a run or job only the fields are read that both forms have.
pub(super) fn tell_row(
    old: &OldNode,
    name: &str,
    key: &[u8],
    value: &[u8],
) -> Result<Vec<Told>, RowError> {
    let is_told = old.told_first.is_some() && FIRST_TOLD.contains(&name);
    let is_any_release = matches!(
        name,
        names::RELATIONSHIP_OUT_KEYSPACE
            | names::DOCUMENT_STATE_KEYSPACE
            | names::BACKEND_IMPORT_KEYSPACE
    );
    if !is_any_release && (old.release != Release::Alpha232 || is_told) {
        return Ok(Vec::new());
    }
    let stops = |what, id: &dyn ToString| Told {
        what,
        stops: true,
        id: id.to_string(),
    };
    let tells = |what, id: &dyn ToString| Told {
        stops: false,
        ..stops(what, id)
    };
    let told = match (name, key.first()) {
        (names::RELATIONSHIP_OUT_KEYSPACE, _) => {
            let sync: SyncRelationship = decode(value)?;
            let source = sync.source.key_prefix().unwrap_or_default();
            let is_open = !source.is_empty() && !source.ends_with('/');
            is_open.then(|| tells(NAMED_SYNCS, &sync.id))
        }
        (names::BACKEND_IMPORT_KEYSPACE, _) => {
            let import: BackendImport = decode(value)?;
            let is_odd = |schedule: String| parse_schedule(&schedule).is_err();
            let is_odd = import.schedule.is_some_and(is_odd);
            is_odd.then(|| tells(ODD_SCHEDULES, &import.import_id))
        }
        (names::WORKFLOW_RUN_KEYSPACE, _) => {
            type Head = (
                (Ulid, RealmId, GroupId, Ulid, String, u32, Ulid),
                RunState,
                NodeId,
            );
            let (((run_id, ..), state, node), _) = postcard::take_from_bytes::<Head>(value)?;
            // The others are copies, and the node of such a run stops itself.
            Some(match node == old.node && state.is_active() {
                true => stops(OPEN_RUNS, &run_id),
                false => tells(AGAIN_RUNS, &run_id),
            })
        }
        (names::WORKFLOW_CACHE_KEYSPACE, _) => Some(tells(OLD_RESULTS, &hex::encode(key))),
        (names::APPLIED_SYNC_KEYSPACE, _) => Some(stops(OPEN_FOLLOWS, &hex::encode(key))),
        (names::EVENT_JOURNAL_KEYSPACE, Some(&AUTO_PENDING_ROW)) => {
            type Head = (SourceKind, GroupId, [String; 3]);
            let ((kind, _, [.., run_id]), _) = postcard::take_from_bytes::<Head>(value)?;
            let is_open =
                kind == SourceKind::RunFinished && old.get(name, &finished_run_key(key))?.is_none();
            is_open.then(|| stops(UNSEEN_RUNS, &run_id))
        }
        (names::NFS_STATE_KEYSPACE, tag) => {
            // One that cannot be read may name a file as well.
            if tag == Some(&CLOSE_TAG) {
                PendingCloseRecord::from_bytes(value)?;
            }
            holds_checkpoint(key, value).then(|| stops(OPEN_WRITES, &hex::encode(key)))
        }
        (names::REALM_CONFIG_KEYSPACE, _) => {
            let config: RealmConfigDocument = decode(value)?;
            let lone = lone_ends(old, &config)?.into_iter();
            return Ok(lone.map(|hash| stops(LONE_ENDS, &hash)).collect());
        }
        (names::DOCUMENT_STATE_KEYSPACE, _) => {
            let state: AdminDocumentState = decode(value)?;
            let rules = strict_rules(&state, old.realm).into_iter();
            let rules = rules.map(|(locks_out, rule)| match locks_out {
                true => stops(STRICT_RULES, &rule),
                false => tells(DOUBTED_RULES, &rule),
            });
            let mut told: Vec<_> = rules.collect();
            if old.release == Release::Alpha232 {
                let early = revoked_ends(&state)
                    .filter(|end| end.is_early && end.hash == user_cutoff_hash(&end.owner));
                told.extend(early.map(|end| tells(EARLY_CUTS, &end.owner)));
            }
            return Ok(told);
        }
        (names::FAMILY_RECORD_KEYSPACE, _) => {
            // The first of the records is the description of the job.
            type Head = (RealmId, u32, SubmissionId, JobId);
            let head = (value.get(size_of::<RealmId>()) == Some(&0))
                .then(|| postcard::take_from_bytes::<Head>(value));
            head.transpose()?
                .map(|((.., job_id), _)| tells(OLD_JOBS, &job_id))
        }
        (names::JOB_KEYSPACE, _) => compute_job(value)?
            .filter(|(_, state)| !state.is_terminal())
            .map(|(job_id, _)| tells(OPEN_JOBS, &job_id)),
        (names::JOB_COMMIT_KEYSPACE, _) => {
            // Both rows have the same key.
            let job = old.get(names::JOB_KEYSPACE, key)?;
            let job = job.map(|job| compute_job(&job)).transpose()?.flatten();
            job.map(|(job_id, _)| tells(OLD_RECEIPTS, &job_id))
        }
        (names::PLUGIN_WORK_KEYSPACE, Some(&WORK_ROW)) => {
            let work: WorkRow = decode(value)?;
            let is_sent = work.state == WorkState::Dispatched
                || matches!(work.boundary, Some(SendBoundary::Sending { .. }));
            let is_open = work.kind == WorkKind::Recipe && work.state != WorkState::Settled;
            (is_open && is_sent).then(|| tells(OLD_TASKS, &work.work_id))
        }
        (names::PLUGIN_REPLAYS_KEYSPACE, Some(&REPLAY_ROW)) => {
            let replay: ReplayRow = decode(value)?;
            let install = row_id(key)?;
            let mut installs = old.config()?.installs.iter();
            let is_current = installs
                .any(|known| known.install_id == install && known.revision == replay.next.revision);
            (!is_current).then(|| tells(OLD_REPLAYS, &install))
        }
        (names::AUTOMATIONS_KEYSPACE | names::AUTOMATION_RUNS_KEYSPACE, _) => {
            let hidden = made_private(name, key, value)?;
            hidden
                .map(|_| Ok::<_, RowError>(tells(HIDDEN_DATASETS, &row_id(key)?)))
                .transpose()?
        }
        (names::SHARE_LINK_KEYSPACE, _) => {
            let link = read_link(&old.open_sealed(name, key, value)?)?;
            let config = old.config()?;
            let cutoff = config.user_cutoff(&link.created_by, config.revocation_floor);
            let ends = link.revoked_at.is_none() && link.cut_off(cutoff);
            ends.then(|| tells(ENDED_LINKS, &link.id))
        }
        (names::USER_KEYSPACE, _) => {
            let user: User = decode(value)?;
            let is_merged = user.attributes.contains_key(MERGED_INTO_ATTRIBUTE);
            is_merged.then(|| tells(MERGED_USERS, &user.user_id))
        }
        (names::TRANSITION_KEYSPACE, _) => {
            let change: EncryptionTransition = decode(value)?;
            let is_open = change.state != TransitionState::Finished;
            is_open.then(|| tells(OPEN_KEYS, &String::from_utf8_lossy(key)))
        }
        (
            names::APPLIED_ORDER_KEYSPACE
            | names::LAUNCH_CLOSURE_KEYSPACE
            | names::PROVENANCE_SPOOL_KEYSPACE,
            _,
        ) => Some(tells(LEFT_ROWS, &name)),
        _ => None,
    };
    Ok(told.into_iter().collect())
}

/// The rules in `state` that this release answers with an error, which refuses the request, and
/// whether that keeps people from correcting them. Each text is also tried without its guard.
fn strict_rules(state: &AdminDocumentState, realm: RealmId) -> Vec<(bool, String)> {
    let rules =
        (state.materialized_realm_policies()).or_else(|| state.materialized_group_policies());
    let (place, path) = match &state.target {
        AdminDocumentTarget::Group { group_id } => (
            format!("group {group_id}"),
            format!("/{realm}/g/{group_id}/admin/config"),
        ),
        _ => ("the realm".to_string(), format!("/{realm}/admin/config")),
    };
    // Whoever corrects a rule is signed in and reads the whole set first, which a change replaces.
    let signed_in = UserId::nil(realm).to_string();
    let fails = |rule: &RequestPolicy, user: &str| {
        // A rule that cannot be read refuses every request, even if it is switched off.
        let Ok(set) = CompiledPolicySet::compile(std::slice::from_ref(rule)) else {
            return true;
        };
        ["read", "write"].iter().any(|permission| {
            let request =
                PolicyRequest::basic(path.clone(), permission.to_string(), user.to_string());
            let trace = set.evaluate_traced(&request).trace;
            let mut details = trace.iter().filter_map(|entry| entry.detail.as_ref());
            details.any(|detail| detail.ends_with("No such overload"))
        })
    };
    let tried = rules.into_iter().flatten().filter_map(|rule| {
        let mut texts = rule.when.iter().chain([&rule.expression]);
        let is_strict = texts.any(|text| {
            let alone = RequestPolicy {
                when: None,
                expression: text.clone(),
                ..rule.clone()
            };
            fails(&alone, "") || fails(&alone, &signed_in)
        });
        let name = format!("`{}` of {place}", rule.name);
        is_strict.then(|| (fails(&rule, &signed_in), name))
    });
    tried.collect()
}

/// What the rows tell that the first steps delete or change. Of a row that cannot be read these
/// steps decide themselves.
pub(super) fn tell_first(old: &OldNode) -> Result<Vec<Told>, BackupError> {
    let mut found = Vec::new();
    for name in FIRST_TOLD {
        for row in old.rows(name)? {
            let (key, value) = row?;
            match tell_row(old, name, &key, &value) {
                Ok(told) => found.extend(told),
                Err(RowError::Stopped(error)) => return Err(error),
                Err(RowError::Unreadable(_)) => {}
            }
        }
    }
    Ok(found)
}

/// Hands what the rows told to the operator, each with its number. Whatever stops the migration is
/// named in full.
pub(super) fn report_told(run: &mut Run<'_>) {
    for told in run.old.told_first.iter().flatten() {
        run.told.entry(told.what).or_default().push(told.clone());
    }
    for (what, told) in std::mem::take(&mut run.told) {
        let number = told.len();
        let ids: Vec<_> = told.iter().map(|told| told.id.as_str()).collect();
        if told.iter().any(|told| told.stops) {
            run.problems.push(format!(
                "{number} {what}: {}. Only the old release can solve this",
                ids.join(", ")
            ));
        } else if TO_CORRECT.contains(&what) {
            (run.notes).push(format!("{number} {what}: {}", ids.join(", ")));
        } else if let Some(first) = ids.first() {
            run.notes
                .push(format!("{number} {what}. The first one is {first}"));
        }
    }
}

/// Gives each workflow run its storage rules and the bucket of its task files, which the old release
/// did not note. Both are empty, and nothing of the run counts for another one: with a cache of its
/// own, a resumed run starts all its steps again, and it asks again for the files behind links.
pub(super) fn renew_runs(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.each_row(name, |new, key, value| {
        let mut record: WorkflowRunRecord = decode(&[value, &[0, 0]].concat())?;
        record.cache_scope = CacheScope::Run;
        (record.captured_remote).retain(|input| input.captured.link.is_none());
        let value = record.to_bytes().map_err(RowError::unreadable)?;
        new.write(name, key, &value)?;
        Ok(Fate::Rewritten)
    })
}

/// Keeps the logs of the workflow runs without the results that wait for the end of their step.
pub(super) fn keep_logs(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.each_row(name, |new, key, value| {
        if key.get(16) == Some(&b'v') {
            return Ok(Fate::Dropped);
        }
        new.write(name, key, value)?;
        Ok(Fate::Unread)
    })
}

/// Keeps the work of plugins and marks each open one, since this release looks only for the marks.
pub(super) fn mark_work(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.each_row(name, |new, key, value| {
        new.write(name, key, value)?;
        if key.first() == Some(&WORK_ROW) {
            let work: WorkRow = decode(value)?;
            if work.is_open() {
                new.write(name, &open_key(row_id(key)?, work.work_id), key)?;
            }
        }
        Ok(Fate::Kept)
    })
}

/// Lets automations and their runs ask for private datasets only. The old release kept the wish for a
/// public one and made a private one all the same.
pub(super) fn keep_private(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.each_row(name, |new, key, value| {
        let changed = made_private(name, key, value)?;
        new.write(name, key, changed.as_deref().unwrap_or(value))?;
        Ok(match changed {
            Some(_) => Fate::Rewritten,
            None => Fate::Kept,
        })
    })
}

/// The row of an automation or of its run without any public dataset, if it had one.
fn made_private(name: &str, key: &[u8], value: &[u8]) -> Result<Option<Vec<u8>>, RowError> {
    let is_hidden = |spec: &mut Spec| {
        let mut is_changed = false;
        for stage in &mut spec.stages {
            if let StageKind::Dataset { public, .. } = &mut stage.kind {
                is_changed |= std::mem::take(public);
            }
        }
        is_changed
    };
    Ok(match (name, key.first()) {
        (names::AUTOMATIONS_KEYSPACE, Some(&RECORD_ROW)) => {
            let mut automation: Automation = decode(value)?;
            let mut is_changed = is_hidden(&mut automation.spec);
            if let Some(pending) = &mut automation.pending {
                is_changed |= is_hidden(&mut pending.spec);
            }
            is_changed.then(|| automation.to_bytes()).transpose()?
        }
        (names::AUTOMATION_RUNS_KEYSPACE, Some(&FIRING_ROW)) => {
            let mut firing: Firing = decode(value)?;
            let is_changed = is_hidden(&mut firing.spec);
            is_changed.then(|| firing.to_bytes()).transpose()?
        }
        _ => None,
    })
}

/// The revoked tokens whose end the settings hold and their recorded state does not. The decision
/// builds the settings from the state alone, so these would count again.
fn lone_ends(old: &OldNode, config: &RealmConfigDocument) -> Result<Vec<String>, RowError> {
    let realm_id = config.realm_id;
    let state = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
    let state = old.get(names::DOCUMENT_STATE_KEYSPACE, &state)?;
    let state = state.map(|state| decode::<AdminDocumentState>(&state));
    let floor = config.revocation_floor;
    let known = state.transpose()?;
    let known = known.map(|state| state.revocation_index(floor).materialized());
    let known = known.unwrap_or_default();
    let lone = config.revoked_tokens.iter().filter(|entry| {
        let recorded = known.get(&entry.token_hash).copied().unwrap_or(0);
        revocation_live(entry.expires_at, floor) && recorded < entry.expires_at
    });
    Ok(lone.map(|entry| entry.token_hash.clone()).collect())
}

/// The id and state of a stored job that ran on compute resources.
fn compute_job(value: &[u8]) -> Result<Option<(JobId, JobState)>, RowError> {
    type Head = (JobId, JobPayload, JobState);
    let ((job_id, payload, state), _) = postcard::take_from_bytes::<Head>(value)?;
    Ok(matches!(payload, JobPayload::Execution(_)).then_some((job_id, state)))
}

/// The id behind the first byte of a key, which tells the kind of the row.
fn row_id(key: &[u8]) -> Result<Ulid, RowError> {
    let id = key.get(1..).and_then(|id| id.first_chunk());
    let id = id.ok_or_else(|| RowError::unreadable("its key is too short"))?;
    Ok(Ulid::from_bytes(*id))
}

#[cfg(test)]
#[path = "later_tests.rs"]
mod tests;
