//! Durable pending-row journal matcher turning node events into automation firings or kept rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::applet::record::{
    Applet, Lifecycle as AppletLifecycle, SubmissionReceipt, applet_key, submission_key,
};
use aruna_core::automation::firing::TriggerPayload;
use aruna_core::automation::glob::glob_match;
use aruna_core::automation::keys::{kept_key, seen_key};
use aruna_core::automation::record::{
    Automation, KeptEvent, Lifecycle, PauseReason, RunStatus, Trigger,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StagingSourceError;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATIONS_KEYSPACE, EVENT_JOURNAL_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::plugin_runs::{AUTO_PENDING_ROW, SourceEvent, SourceKind, finished_run_key};
use aruna_core::structs::execution::workflow_run::{
    FinishedRun, RunState, WorkflowRunRecord, run_key,
};
use aruna_core::structs::identity::features::{Feature, resolve};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{GroupId, Key};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use byteview::ByteView;
use ulid::Ulid;

use super::change::{AutomationChange, WriteAutoOperation};
use super::copy_stage::source_length;
use super::start::{AdmitFiringOp, AdmitOutcome, parse_upload};
use super::{AutomationError, autos_page};
use crate::plugins::journal::{JournalRow, journal_page};
use crate::plugins::rows::StoreError;

const MATCH_BATCH: usize = 128;

/// Continuation state carried across worker turns within one bounded journal sweep.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatchCursor {
    pub after: Vec<u8>,
    pub end_key: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MatchReport {
    pub scanned: usize,
    pub fired: usize,
    pub skipped: usize,
    pub kept: usize,
    pub paused: usize,
    pub deferred: usize,
    pub next_cursor: Option<MatchCursor>,
}

/// Scans `EVENT_JOURNAL_KEYSPACE` `AUTO_PENDING_ROW` rows and fires or keeps matched events while
/// enforcing self-loop guards, node/group feature switches, conditions, chain depth and limits.
#[derive(Debug, PartialEq)]
pub struct MatchEventsOperation {
    realm_id: RealmId,
    disabled_features: BTreeSet<Feature>,
    after: Option<Vec<u8>>,
    end_key: Option<Vec<u8>>,
    ids: IdMint,
    now_ms: u64,
    config: Option<RealmConfigDocument>,
    autos: Vec<Automation>,
    rows: Vec<JournalRow>,
    current_row: Option<(Vec<u8>, SourceKind, RowDisposition)>,
    matches: Vec<PendingMatch>,
    report: MatchReport,
    step: MatchStep,
}

impl Operation for MatchEventsOperation {
    type Output = MatchReport;
    type Error = AutomationError;

    /// Only the matcher timer keeps events; a firing checks the source in its own transaction.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, seed: u128) {
        self.ids = IdMint::new(seed);
    }

    fn first(&mut self) -> Result<Next<MatchReport>, AutomationError> {
        if self.end_key.is_some() {
            self.step = MatchStep::Journal;
            return Ok(Next::Call(IoCall::child(journal_page(
                AUTO_PENDING_ROW,
                self.after.clone(),
                MATCH_BATCH,
            ))));
        }
        self.step = MatchStep::LastKey;
        Ok(Next::Call(IoCall::from(Effect::Storage(
            StorageEffect::Last {
                key_space: EVENT_JOURNAL_KEYSPACE,
                prefix: Some(Key::from(vec![AUTO_PENDING_ROW])),
                txn_id: None,
            },
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<MatchReport>, AutomationError> {
        match std::mem::replace(&mut self.step, MatchStep::Write) {
            MatchStep::LastKey => self.last_key_read(result),
            MatchStep::Journal => self.journal_read(result),
            MatchStep::Config => self.config_read(result),
            MatchStep::Autos => self.autos_read(result),
            MatchStep::Seen {
                automation_index,
                event,
            } => self.seen_checked(result, automation_index, event),
            MatchStep::EnrichUpload {
                automation_index,
                event,
                bucket,
                version_id,
                key,
            } => self.upload_checked(result, automation_index, *event, bucket, version_id, key),
            MatchStep::Enrich {
                automation_index,
                event,
            } => match event.kind {
                SourceKind::AppletSubmission => {
                    self.submission_read(result, automation_index, *event)
                }
                SourceKind::RunFinished => self.run_read(result, automation_index, *event),
                _ => self.next_match(),
            },
            MatchStep::PauseChain {
                automation_index,
                event,
                payload,
            } => self.chain_paused(result, automation_index, *event, *payload),
            MatchStep::Admit {
                automation_index,
                event,
                payload,
            } => self.admit_answered(result, automation_index, *event, *payload),
            MatchStep::Write => {
                result.done()?;
                self.next_match()
            }
            MatchStep::DropPending => {
                result.done()?;
                self.next_row()
            }
        }
    }
}

impl MatchEventsOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            disabled_features: BTreeSet::new(),
            after: None,
            end_key: None,
            ids: IdMint::default(),
            now_ms: 0,
            config: None,
            autos: Vec::new(),
            rows: Vec::new(),
            current_row: None,
            matches: Vec::new(),
            report: MatchReport::default(),
            step: MatchStep::LastKey,
        }
    }

    pub fn with_cursor(mut self, cursor: Option<MatchCursor>) -> Self {
        if let Some(cursor) = cursor {
            self.after = Some(cursor.after);
            self.end_key = Some(cursor.end_key);
        } else {
            self.after = None;
            self.end_key = None;
        }
        self
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }

    fn last_key_read(&mut self, result: IoResult) -> Result<Next<MatchReport>, AutomationError> {
        let (rows, _) = result.page()?;
        let Some((last_key, _)) = rows.into_iter().next() else {
            return Ok(Next::Done(std::mem::take(&mut self.report)));
        };
        self.end_key = Some(last_key.to_vec());
        self.step = MatchStep::Journal;
        Ok(Next::Call(IoCall::child(journal_page(
            AUTO_PENDING_ROW,
            self.after.clone(),
            MATCH_BATCH,
        ))))
    }

    fn journal_read(&mut self, result: IoResult) -> Result<Next<MatchReport>, AutomationError> {
        let (mut rows, next) = result
            .child::<(Vec<JournalRow>, Option<Vec<u8>>), StoreError>()?
            .map_err(|error| AutomationError::Storage(error.detail()))?;
        self.report.next_cursor = next.and_then(|after| {
            let end_key = self.end_key.as_ref()?;
            (after.as_slice() < end_key.as_slice()).then(|| MatchCursor {
                after,
                end_key: end_key.clone(),
            })
        });
        self.report.scanned = rows.len();
        if rows.is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.report)));
        }
        rows.reverse();
        self.rows = rows;
        self.step = MatchStep::Config;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn config_read(&mut self, result: IoResult) -> Result<Next<MatchReport>, AutomationError> {
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(|error| AutomationError::Storage(error.to_string()))?;
        self.config = Some(config);
        self.step = MatchStep::Autos;
        Ok(Next::Call(autos_page(None)))
    }

    fn autos_read(&mut self, result: IoResult) -> Result<Next<MatchReport>, AutomationError> {
        let (rows, next) = result.page()?;
        for (_, value) in rows {
            let auto = Automation::from_bytes(&value)?;
            if auto.lifecycle != Lifecycle::Removed {
                self.autos.push(auto);
            }
        }
        if let Some(after) = next {
            self.step = MatchStep::Autos;
            return Ok(Next::Call(autos_page(Some(after))));
        }
        self.next_row()
    }

    fn seen_checked(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: Box<SourceEvent>,
    ) -> Result<Next<MatchReport>, AutomationError> {
        if result.value()?.is_some() {
            return self.next_match();
        }
        match event.kind {
            SourceKind::DataUploaded => {
                let Some((bucket, version_id, key)) = parse_upload(&event) else {
                    return self.next_match();
                };
                let head = HeadObjectOperation::new(HeadObjectInput {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    version_id: Some(version_id),
                });
                self.step = MatchStep::EnrichUpload {
                    automation_index,
                    event,
                    bucket,
                    version_id,
                    key,
                };
                Ok(Next::Call(IoCall::child(head)))
            }
            SourceKind::AppletSubmission => {
                let (Ok(applet_id), Ok(version_id)) = (
                    Ulid::from_string(&event.resource),
                    Ulid::from_string(&event.revision),
                ) else {
                    return self.next_match();
                };
                self.step = MatchStep::Enrich {
                    automation_index,
                    event,
                };
                Ok(Next::Call(IoCall::Read(vec![
                    (APPLETS_KEYSPACE, submission_key(applet_id, version_id)),
                    (APPLETS_KEYSPACE, applet_key(applet_id)),
                ])))
            }
            SourceKind::RunFinished => {
                let Ok(run_id) = Ulid::from_string(&event.revision) else {
                    return self.next_match();
                };
                let (pending, ..) = self.current_row.as_ref().ok_or(IoError::Unfinished)?;
                let finished = finished_run_key(pending);
                self.step = MatchStep::Enrich {
                    automation_index,
                    event,
                };
                Ok(Next::Call(IoCall::Read(vec![
                    (WORKFLOW_RUN_KEYSPACE, run_key(run_id)),
                    (EVENT_JOURNAL_KEYSPACE, Key::from(finished)),
                ])))
            }
            _ => self.next_match(),
        }
    }

    fn upload_checked(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: SourceEvent,
        bucket: String,
        version_id: Ulid,
        key: String,
    ) -> Result<Next<MatchReport>, AutomationError> {
        let size_bytes = match result.child::<HeadObjectResult, HeadObjectError>()? {
            Ok(head) => source_length(&head),
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker
                | HeadObjectError::StagingSourceError(
                    StagingSourceError::NotFound | StagingSourceError::AccessDenied,
                ),
            ) => None,
            Err(_) => {
                self.retain_current();
                return self.next_match();
            }
        };
        let payload = TriggerPayload::DataUploaded {
            bucket,
            key,
            version_id,
            path: event.path.clone(),
            size_bytes,
        };
        self.decide(automation_index, event, payload)
    }

    fn submission_read(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: SourceEvent,
    ) -> Result<Next<MatchReport>, AutomationError> {
        let values = result.values()?;
        let Some(bytes) = values.first().and_then(Option::as_ref) else {
            return self.next_match();
        };
        let receipt = SubmissionReceipt::from_bytes(bytes)?;
        let auto = &self.autos[automation_index];
        let explicit = auto.spec.triggers.iter().any(|trigger| {
            matches!(
                trigger,
                Trigger::AppletSubmission { applet_id: Some(target_id) }
                    if *target_id == receipt.applet_id
            )
        });
        if !explicit {
            let linked = values
                .get(1)
                .and_then(Option::as_deref)
                .and_then(|raw| Applet::from_bytes(raw).ok())
                .is_some_and(|applet| {
                    applet.lifecycle != AppletLifecycle::TakenDown
                        && applet.group_id == auto.group_id
                        && applet.automations.contains(&auto.automation_id)
                });
            if !linked {
                return self.next_match();
            }
        }
        let payload = TriggerPayload::AppletSubmission {
            applet_id: receipt.applet_id,
            version_id: receipt.version_id,
            pseudonym: receipt.pseudonym,
            guest: receipt.guest,
            outside_input: receipt.outside_input || receipt.guest,
            bucket: receipt.bucket,
            key: receipt.key,
            files: receipt.files,
        };
        self.decide(automation_index, event, payload)
    }

    fn run_read(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: SourceEvent,
    ) -> Result<Next<MatchReport>, AutomationError> {
        // The finished run row keeps the trigger fields once the run row is deleted.
        let [live, kept] = aruna_core::rows::values::<2>(result)?;
        let run = match (live, kept) {
            (Some(row), _) => FinishedRun::from(&WorkflowRunRecord::from_bytes(&row)?),
            (None, Some(kept)) => FinishedRun::from_bytes(&kept)?,
            (None, None) => return self.next_match(),
        };
        let auto = &self.autos[automation_index];
        if run
            .automation
            .as_ref()
            .is_some_and(|origin| origin.automation_id == auto.automation_id)
        {
            return self.next_match();
        }
        let status = match run.state {
            RunState::Succeeded => RunStatus::Succeeded,
            RunState::Failed => RunStatus::Failed,
            _ => return self.next_match(),
        };
        let run_applet = run
            .automation
            .as_ref()
            .and_then(|origin| origin.applet_id)
            .or_else(|| run.applet.as_ref().map(|origin| origin.applet_id));
        let matched = auto.spec.triggers.iter().any(|trigger| match trigger {
            Trigger::RunFinished {
                workflow_id,
                status: want_status,
                applet_id: want_applet,
            } => {
                *workflow_id == run.workflow_id
                    && want_status.is_none_or(|wanted| wanted == status)
                    && want_applet.is_none_or(|wanted| Some(wanted) == run_applet)
            }
            _ => false,
        });
        if !matched {
            return self.next_match();
        }
        let depth = run
            .automation
            .as_ref()
            .map_or(0, |origin| origin.depth)
            .saturating_add(1);
        let outside_input = run
            .automation
            .as_ref()
            .is_some_and(|origin| origin.outside_input)
            || run
                .applet
                .as_ref()
                .is_some_and(|origin| origin.outside_input);
        let run_visitor = run
            .automation
            .as_ref()
            .and_then(|origin| origin.visitor.clone())
            .or_else(|| {
                run.applet
                    .as_ref()
                    .and_then(|origin| origin.visitor.clone())
            });
        let payload = TriggerPayload::RunFinished {
            workflow_id: run.workflow_id,
            run_id: run.run_id,
            status,
            outputs: run.outputs,
            applet_id: run_applet,
            visitor: run_visitor,
            outside_input,
            depth,
        };
        self.decide(automation_index, event, payload)
    }

    fn chain_paused(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: SourceEvent,
        payload: TriggerPayload,
    ) -> Result<Next<MatchReport>, AutomationError> {
        if let Ok(updated) = result.child::<Automation, AutomationError>()? {
            self.autos[automation_index] = updated;
            self.report.paused += 1;
        }
        self.write_kept(automation_index, event, payload, "chain_depth")
    }

    fn admit_answered(
        &mut self,
        result: IoResult,
        automation_index: usize,
        event: SourceEvent,
        payload: TriggerPayload,
    ) -> Result<Next<MatchReport>, AutomationError> {
        match result.child::<AdmitOutcome, AutomationError>()? {
            Ok(AdmitOutcome::Created(_)) => {
                self.report.fired += 1;
                self.next_match()
            }
            Ok(AdmitOutcome::Skipped(_)) => {
                self.report.skipped += 1;
                self.next_match()
            }
            Ok(AdmitOutcome::ChainDepth) => {
                self.pause_chain_depth(automation_index, event, payload)
            }
            Ok(AdmitOutcome::AlreadySeen | AdmitOutcome::Existing(_) | AdmitOutcome::Unmatched) => {
                self.next_match()
            }
            Err(AutomationError::Limited { reason, .. }) => {
                let kept_reason = if reason.contains("active") {
                    "max_active_firings"
                } else {
                    "rate_limited"
                };
                self.write_kept(automation_index, event, payload, kept_reason)
            }
            Err(AutomationError::Conflict(_)) => {
                self.write_kept(automation_index, event, payload, "paused")
            }
            Err(AutomationError::NotFound) => self.next_match(),
            Err(error) => Err(error),
        }
    }

    fn next_match(&mut self) -> Result<Next<MatchReport>, AutomationError> {
        if let Some(pending) = self.matches.pop() {
            let key = seen_key(
                self.autos[pending.automation_index].automation_id,
                &pending.event.source,
            );
            self.step = MatchStep::Seen {
                automation_index: pending.automation_index,
                event: Box::new(pending.event),
            };
            return Ok(Next::Call(IoCall::Read(vec![(AUTOMATIONS_KEYSPACE, key)])));
        }
        if let Some((row_key, kind, disposition)) = self.current_row.take() {
            match disposition {
                RowDisposition::Drop => {
                    let finished = finished_run_key(&row_key);
                    let mut drops = vec![(EVENT_JOURNAL_KEYSPACE, Key::from(row_key))];
                    if kind == SourceKind::RunFinished {
                        drops.push((EVENT_JOURNAL_KEYSPACE, Key::from(finished)));
                    }
                    self.step = MatchStep::DropPending;
                    return Ok(Next::Call(IoCall::Delete(drops)));
                }
                RowDisposition::Retain => {
                    self.report.deferred += 1;
                }
            }
        }
        self.next_row()
    }

    fn next_row(&mut self) -> Result<Next<MatchReport>, AutomationError> {
        let Some((row_key, event)) = self.rows.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.report)));
        };
        self.current_row = Some((row_key, event.kind, RowDisposition::Drop));
        for automation_index in 0..self.autos.len() {
            if Self::coarse_matches(&self.autos[automation_index], &event) {
                self.matches.push(PendingMatch {
                    automation_index,
                    event: event.clone(),
                });
            }
        }
        self.matches.reverse();
        self.next_match()
    }

    fn write_kept(
        &mut self,
        automation_index: usize,
        event: SourceEvent,
        payload: TriggerPayload,
        reason: &str,
    ) -> Result<Next<MatchReport>, AutomationError> {
        let auto_id = self.autos[automation_index].automation_id;
        let event_id = self.ids.mint(self.now_ms);
        let seen = seen_key(auto_id, &event.source);
        let kept = KeptEvent {
            event_id,
            automation_id: auto_id,
            event,
            reason: reason.to_string(),
            kept_at_ms: self.now_ms,
            payload,
        };
        let rows = vec![
            (
                AUTOMATIONS_KEYSPACE,
                kept_key(auto_id, event_id),
                ByteView::from(kept.to_bytes()?),
            ),
            (
                AUTOMATIONS_KEYSPACE,
                seen,
                ByteView::from(self.now_ms.to_be_bytes().to_vec()),
            ),
        ];
        self.report.kept += 1;
        self.step = MatchStep::Write;
        Ok(Next::Call(IoCall::Write(rows)))
    }

    fn pause_chain_depth(
        &mut self,
        automation_index: usize,
        event: SourceEvent,
        payload: TriggerPayload,
    ) -> Result<Next<MatchReport>, AutomationError> {
        let auto = &self.autos[automation_index];
        if auto.lifecycle == Lifecycle::Active {
            let actor = auto.approved_by.unwrap_or(auto.created_by);
            let pause = WriteAutoOperation::node(
                auto.automation_id,
                AutomationChange::Pause(PauseReason::ChainDepth),
                actor,
                self.realm_id,
            );
            self.step = MatchStep::PauseChain {
                automation_index,
                event: Box::new(event),
                payload: Box::new(payload),
            };
            return Ok(Next::Call(IoCall::retry(
                pause,
                &auto.automation_id.to_bytes(),
            )));
        }
        self.write_kept(automation_index, event, payload, "chain_depth")
    }

    fn decide(
        &mut self,
        automation_index: usize,
        event: SourceEvent,
        payload: TriggerPayload,
    ) -> Result<Next<MatchReport>, AutomationError> {
        let auto = &self.autos[automation_index];
        if auto.lifecycle != Lifecycle::Active {
            return self.write_kept(automation_index, event, payload, auto.lifecycle.as_str());
        }
        if !self.feature_on(Feature::Automations, auto.group_id) {
            return self.write_kept(automation_index, event, payload, "feature_disabled");
        }
        if matches!(payload, TriggerPayload::AppletSubmission { .. })
            && !self.feature_on(Feature::Applets, auto.group_id)
        {
            return self.write_kept(automation_index, event, payload, "applets_disabled");
        }
        let auto_id = auto.automation_id;
        let firing_id = self.ids.mint(self.now_ms);
        let admit = AdmitFiringOp::journal(
            auto_id,
            firing_id,
            event.source.clone(),
            event.actor,
            payload.clone(),
            self.now_ms,
        );
        self.step = MatchStep::Admit {
            automation_index,
            event: Box::new(event),
            payload: Box::new(payload),
        };
        Ok(Next::Call(IoCall::retry(admit, &auto_id.to_bytes())))
    }

    fn retain_current(&mut self) {
        if let Some((_, _, disposition)) = &mut self.current_row {
            *disposition = RowDisposition::Retain;
        }
    }

    fn feature_on(&self, feature: Feature, group_id: GroupId) -> bool {
        let Some(config) = &self.config else {
            return false;
        };
        resolve(config, &self.disabled_features, feature, Some(&group_id)).on
    }

    fn coarse_matches(auto: &Automation, event: &SourceEvent) -> bool {
        if auto.group_id != event.group_id || auto.lifecycle == Lifecycle::Removed {
            return false;
        }
        if auto.account.is_some() && event.actor == auto.account {
            return false;
        }
        match event.kind {
            SourceKind::DataUploaded => {
                let Some((bucket, _, key)) = parse_upload(event) else {
                    return false;
                };
                let file = key.rsplit('/').next().unwrap_or(&key);
                auto.spec.triggers.iter().any(|trigger| match trigger {
                    Trigger::DataUploaded {
                        bucket: trigger_bucket,
                        prefix,
                        pattern,
                    } => {
                        bucket == *trigger_bucket
                            && key.starts_with(prefix)
                            && pattern.as_deref().is_none_or(|glob| glob_match(glob, file))
                    }
                    _ => false,
                })
            }
            SourceKind::AppletSubmission => {
                let Ok(applet_id) = Ulid::from_string(&event.resource) else {
                    return false;
                };
                auto.spec.triggers.iter().any(|trigger| match trigger {
                    Trigger::AppletSubmission {
                        applet_id: Some(target_id),
                    } => *target_id == applet_id,
                    Trigger::AppletSubmission { applet_id: None } => true,
                    _ => false,
                })
            }
            SourceKind::RunFinished => {
                let Ok(workflow_id) = Ulid::from_string(&event.resource) else {
                    return false;
                };
                auto.spec.triggers.iter().any(|trigger| {
                    matches!(
                        trigger,
                        Trigger::RunFinished {
                            workflow_id: target_workflow,
                            ..
                        } if *target_workflow == workflow_id
                    )
                })
            }
            _ => false,
        }
    }
}

#[derive(Debug, PartialEq)]
enum MatchStep {
    LastKey,
    Config,
    Autos,
    Journal,
    Seen {
        automation_index: usize,
        event: Box<SourceEvent>,
    },
    EnrichUpload {
        automation_index: usize,
        event: Box<SourceEvent>,
        bucket: String,
        version_id: Ulid,
        key: String,
    },
    Enrich {
        automation_index: usize,
        event: Box<SourceEvent>,
    },
    PauseChain {
        automation_index: usize,
        event: Box<SourceEvent>,
        payload: Box<TriggerPayload>,
    },
    Admit {
        automation_index: usize,
        event: Box<SourceEvent>,
        payload: Box<TriggerPayload>,
    },
    Write,
    DropPending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowDisposition {
    Drop,
    Retain,
}

#[derive(Debug, PartialEq)]
struct PendingMatch {
    automation_index: usize,
    event: SourceEvent,
}

#[cfg(test)]
#[path = "pending_row_tests.rs"]
mod tests;
