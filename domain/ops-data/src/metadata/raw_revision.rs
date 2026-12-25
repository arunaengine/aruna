//! Prepares the raw revision a materialized event leaves.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::RAW_REVISION_KEYSPACE;
use aruna_core::metadata::{
    MetadataError, MetadataEventPayload, MetadataEventRecord, MetadataMergedRevision,
    MetadataRawRevision, raw_context_digest, resolve_raw_revision,
};
use aruna_core::operation::Operation;
use aruna_core::storage_entries::raw_revision_key;
use byteview::ByteView;
use ulid::Ulid;

use crate::metadata::raw_events::{RawBaseIdentity, RawLoadBudget, RawReadError, RawRevisionState};
use crate::metadata::revision_read::RawStateOperation;

fn event_size(event: &MetadataEventRecord) -> Result<usize, RawReadError> {
    Ok(postcard::experimental::serialized_size(event).map_err(ConversionError::from)?)
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RawStateCache {
    loaded: bool,
    state: Option<RawRevisionState>,
}

#[derive(Debug, PartialEq)]
pub struct RawEventPlan {
    pub revision: Option<MetadataRawRevision>,
    /// The row of a merged state; until the first merge the create itself tells the state.
    pub state_write: Option<(&'static str, ByteView, ByteView)>,
    pub(super) state: RawRevisionState,
}

impl RawStateCache {
    /// The state of a document as it was read.
    pub(super) fn of(state: Option<RawRevisionState>) -> Self {
        let loaded = true;
        Self { loaded, state }
    }
}

impl RawEventPlan {
    pub fn cache(&self, cache: &mut RawStateCache) {
        cache.loaded = true;
        cache.state = Some(self.state.clone());
    }

    fn new(event: &MetadataEventRecord, state: RawRevisionState) -> Result<Self, RawReadError> {
        let state_write = match state.merged {
            true => Some((
                RAW_REVISION_KEYSPACE,
                raw_revision_key(event.record.document_id),
                ByteView::from(postcard::to_allocvec(&state).map_err(ConversionError::from)?),
            )),
            false => None,
        };
        Ok(Self {
            revision: state.revision.clone(),
            state_write,
            state,
        })
    }
}

type PlanTurn = Result<Next<RawEventPlan>, RawReadError>;

/// The raw state after a create `event`: its own, unless a batch merged before it. Once a batch
/// has merged the revision comes from the graph, so the create's text must not replace it.
#[derive(Debug, PartialEq)]
pub struct PrepareRawOperation {
    event: MetadataEventRecord,
    cache: RawStateCache,
}

impl PrepareRawOperation {
    pub fn new(event: MetadataEventRecord, cache: RawStateCache) -> Self {
        Self { event, cache }
    }

    fn decide(&self, state: Option<RawRevisionState>) -> PlanTurn {
        if let Some(state) = state.filter(|state| state.merged) {
            return Ok(Next::Done(RawEventPlan::new(&self.event, state)?));
        }
        let mut budget = RawLoadBudget::default();
        budget.inspect(event_size(&self.event)?)?;
        budget.accept()?;
        let state = created_raw_state(&self.event)?;
        Ok(Next::Done(RawEventPlan::new(&self.event, state)?))
    }
}

impl Operation for PrepareRawOperation {
    type Output = RawEventPlan;
    type Error = RawReadError;

    fn first(&mut self) -> PlanTurn {
        if self.cache.loaded {
            let state = self.cache.state.clone();
            return self.decide(state);
        }
        let read = RawStateOperation::merged(self.event.record.document_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> PlanTurn {
        let state = result.child::<Option<RawRevisionState>, RawReadError>()??;
        self.decide(state)
    }
}

/// Raw state after `event`'s batch merged and the graph re-rendered. Out-of-order arrival
/// needs no replay: the render describes every batch this node has merged.
#[derive(Debug, PartialEq)]
pub struct PrepareMergedOperation {
    event: MetadataEventRecord,
    render: String,
    findings: u32,
    cache: RawStateCache,
    opening: bool,
}

impl PrepareMergedOperation {
    pub fn new(
        event: MetadataEventRecord,
        (render, findings): (String, u32),
        cache: RawStateCache,
    ) -> Self {
        Self {
            event,
            render,
            findings,
            cache,
            opening: false,
        }
    }

    /// Whether the event may open a closed document. The texts from before are not for its readers,
    /// so none of them stays beside the one of this event.
    pub fn opening(mut self, opening: bool) -> Self {
        self.opening = opening;
        self
    }

    fn merged(&mut self, cached: Option<RawRevisionState>) -> PlanTurn {
        let event = &self.event;
        let mut previous = cached.unwrap_or(RawRevisionState {
            base: None,
            last_event_id: event.event_id,
            revision: None,
            merged: true,
        });
        if self.opening {
            previous.revision = None;
        }
        let render = std::mem::take(&mut self.render);
        let state = merged_raw_state(previous, event, render, self.findings)?;
        Ok(Next::Done(RawEventPlan::new(event, state)?))
    }
}

impl Operation for PrepareMergedOperation {
    type Output = RawEventPlan;
    type Error = RawReadError;

    fn first(&mut self) -> PlanTurn {
        if self.cache.loaded {
            let state = self.cache.state.clone();
            return self.merged(state);
        }
        let read = RawStateOperation::new(self.event.record.document_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> PlanTurn {
        let state = result.child::<Option<RawRevisionState>, RawReadError>()??;
        self.merged(state)
    }
}

/// Only a valid render is displayed: an invalid one is flagged beside the last
/// valid revision so the editor can open it and the export stays sound.
fn merged_raw_state(
    mut state: RawRevisionState,
    event: &MetadataEventRecord,
    render: String,
    findings: u32,
) -> Result<RawRevisionState, MetadataError> {
    state.merged = true;
    state.last_event_id = state.last_event_id.max(event.event_id);
    match state.revision.as_mut() {
        Some(revision) if findings > 0 => {
            revision.merged = Some(MetadataMergedRevision {
                jsonld: render,
                findings,
            });
        }
        _ => state.revision = Some(rendered_revision(render, state.last_event_id)?),
    }
    Ok(state)
}

pub(crate) fn rendered_revision(
    jsonld: String,
    winning_event_id: Ulid,
) -> Result<MetadataRawRevision, MetadataError> {
    let context_digest = raw_context_digest(&jsonld)?;
    let dataset_digest = craqle::canonicalize_jsonld(&jsonld)
        .ok()
        .map(|canonical| canonical.digest);
    Ok(MetadataRawRevision {
        jsonld,
        winning_event_id,
        context_digest,
        dataset_digest,
        merged: None,
    })
}

/// The raw state of a document until its first merge: what its create says.
pub(crate) fn created_raw_state(
    create: &MetadataEventRecord,
) -> Result<RawRevisionState, MetadataError> {
    Ok(RawRevisionState {
        base: raw_base_identity(create),
        last_event_id: create.event_id,
        revision: resolve_raw_revision(std::slice::from_ref(create))?,
        merged: false,
    })
}

fn raw_base_identity(event: &MetadataEventRecord) -> Option<RawBaseIdentity> {
    matches!(&event.payload, MetadataEventPayload::RoCrate { .. }).then_some(RawBaseIdentity {
        updated_at_ms: event.record.updated_at_ms,
        event_id: event.event_id,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use aruna_runner::driver::{DriverContext, drive};

    /// Prepares a merged `event` as a materialization does, keeping the state in `cache`.
    pub(crate) async fn prepare_merged_event(
        context: &DriverContext,
        event: &MetadataEventRecord,
        render: String,
        findings: u32,
        cache: &mut RawStateCache,
    ) -> Result<RawEventPlan, RawReadError> {
        let prepare = PrepareMergedOperation::new(event.clone(), (render, findings), cache.clone());
        let plan = drive(prepare, context).await?;
        plan.cache(cache);
        Ok(plan)
    }
    use crate::metadata::raw_events::{
        RAW_ENCODED_LIMIT, RAW_EVENT_LIMIT, RAW_PAGE_SIZE, validate_raw_entry,
    };
    use aruna_core::storage_entries::document_event_key;

    pub(crate) fn test_event(event_id: Ulid, updated_at_ms: u64) -> MetadataEventRecord {
        crate::testing::metadata_event(event_id, updated_at_ms)
    }

    fn crate_payload(name: &str) -> MetadataEventPayload {
        MetadataEventPayload::RoCrate {
            jsonld: serde_json::json!({
                "@context": "https://w3id.org/ro/crate/1.2/context",
                "@graph": [{
                    "@id": "./",
                    "@type": "Dataset",
                    "name": name
                }]
            })
            .to_string(),
        }
    }

    #[test]
    fn invalid_render_flagged() {
        // Only a valid crate is displayed; an invalid merge is flagged beside it.
        let mut base = test_event(Ulid::from_parts(1, 10), 1);
        base.payload = crate_payload("displayed");
        let state = created_raw_state(&base).unwrap();
        let event = test_event(Ulid::from_parts(2, 10), 2);
        let render = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [{ "@id": "./", "@type": "Dataset", "name": "merged" }]
        })
        .to_string();

        let flagged = merged_raw_state(state, &event, render.clone(), 2).unwrap();

        assert!(flagged.merged);
        let revision = flagged.revision.clone().unwrap();
        assert!(revision.jsonld.contains("\"name\":\"displayed\""));
        assert_eq!(revision.winning_event_id, Ulid::from_parts(1, 10));
        let merged = revision.merged.unwrap();
        assert_eq!(merged.findings, 2);
        assert_eq!(merged.jsonld, render);

        let later = test_event(Ulid::from_parts(3, 10), 3);
        let repaired = merged_raw_state(flagged, &later, render.clone(), 0).unwrap();

        let revision = repaired.revision.unwrap();
        assert_eq!(revision.jsonld, render);
        assert_eq!(revision.winning_event_id, later.event_id);
        assert!(revision.merged.is_none());
    }

    #[test]
    fn rejects_raw_budget() {
        assert_eq!(RAW_PAGE_SIZE, 1);

        let mut bytes = RawLoadBudget::default();
        bytes.inspect(RAW_ENCODED_LIMIT).unwrap();
        assert!(matches!(
            bytes.inspect(1),
            Err(RawReadError::LimitExceeded(_))
        ));

        let mut events = RawLoadBudget::default();
        for _ in 0..RAW_EVENT_LIMIT {
            events.accept().unwrap();
        }
        assert!(events.accept().is_err());
    }

    #[test]
    fn rejects_raw_key() {
        let event_id = Ulid::from_parts(1, 10);
        let event = test_event(event_id, 1);
        let key = document_event_key(event.record.document_id, Ulid::from_parts(2, 10));

        assert!(matches!(
            validate_raw_entry(event.record.document_id, &key, &event),
            Err(RawReadError::InconsistentLog(_))
        ));
    }

    fn render() -> String {
        let MetadataEventPayload::RoCrate { jsonld } = crate_payload("merged") else {
            unreachable!("the crate payload carries JSON-LD");
        };
        jsonld
    }

    fn state_read(state: Option<RawRevisionState>) -> IoResult {
        IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<_, RawReadError>(
            state,
        )))
    }

    fn planned(turn: PlanTurn) -> RawEventPlan {
        match turn {
            Ok(Next::Done(plan)) => plan,
            other => panic!("expected a plan, got {other:?}"),
        }
    }

    #[test]
    fn scaffold_starts_state() {
        let event = test_event(Ulid::from_parts(5, 1), 5);
        let mut prepare = PrepareRawOperation::new(event.clone(), RawStateCache::default());
        assert!(matches!(prepare.first(), Ok(Next::Call(IoCall::Child(_)))));
        let plan = planned(prepare.next(state_read(None)));
        assert_eq!(plan.state, created_raw_state(&event).unwrap());
        assert_eq!(plan.state_write, None);
    }

    #[test]
    fn merged_cache_kept() {
        let event = test_event(Ulid::from_parts(5, 1), 5);
        let state = RawRevisionState {
            base: None,
            last_event_id: Ulid::from_parts(4, 1),
            revision: None,
            merged: true,
        };
        let cache = RawStateCache {
            loaded: true,
            state: Some(state.clone()),
        };
        let plan = planned(PrepareRawOperation::new(event, cache).first());
        assert_eq!(plan.state, state);
        assert!(plan.state_write.is_some());
    }

    #[test]
    fn merge_renders_cached() {
        let event = test_event(Ulid::from_parts(5, 1), 5);
        let cache = RawStateCache {
            loaded: true,
            state: None,
        };
        let mut prepare = PrepareMergedOperation::new(event, (render(), 0), cache);
        let plan = planned(prepare.first());
        let revision = plan.revision.expect("a valid render becomes the revision");
        assert_eq!(revision.jsonld, render());
        assert!(plan.state.merged);
    }

    // A change may break a Profile, and then the last valid text stays beside it. An opening keeps none
    // from before, since its readers were not those of that text.
    #[test]
    fn opening_keeps_none() {
        let before = render().replace("merged", "before");
        let state = RawRevisionState {
            base: None,
            last_event_id: Ulid::from_parts(4, 1),
            revision: Some(rendered_revision(before, Ulid::from_parts(4, 1)).unwrap()),
            merged: true,
        };
        for opening in [false, true] {
            let cache = RawStateCache {
                loaded: true,
                state: Some(state.clone()),
            };
            let event = test_event(Ulid::from_parts(5, 1), 5);
            let prepare = PrepareMergedOperation::new(event, (render(), 1), cache);
            let plan = planned(prepare.opening(opening).first());
            let revision = plan.state.revision.expect("a text is shown");
            assert_eq!(revision.jsonld == render(), opening);
            assert_eq!(revision.merged.is_some(), !opening);
        }
    }

    #[test]
    fn merge_reads_state() {
        let event = test_event(Ulid::from_parts(5, 1), 5);
        // The state before the merge, which only the create may still tell.
        let read = RawStateOperation::new(event.record.document_id);
        let mut prepare =
            PrepareMergedOperation::new(event, (render(), 0), RawStateCache::default());
        assert_eq!(prepare.first(), Ok(Next::Call(IoCall::child(read))));
        let plan = planned(prepare.next(state_read(None)));
        assert!(plan.state.merged);
    }
}
