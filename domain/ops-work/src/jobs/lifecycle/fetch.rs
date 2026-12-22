//! Fetches one bounded page of a job family from its current holders, one holder after another,
//! and pulls such a page into this node's records.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, JobRecordFrame, MAX_RECORD_HOLDERS, NetEffect, PageLimit};
use aruna_core::events::{Event, MetadataAnswer, NetEvent, PeerRequestError};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::placement::{former_holders, resolve_shard_holders};
use aruna_core::structs::execution::job::family::SubmissionId;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use tracing::{debug, warn};

use super::LifecycleError;
use super::closure::ASK_DEADLINE;
use crate::jobs::records::RecordStoreError;
use crate::jobs::records::append::{
    AppendOutcome, AppendRecordConfig, AppendRecordOperation, RecordOrigin,
};
use aruna_core::metadata::protocol::{
    JobPageReply, MetadataTransportMessage, decode_message, encode_message, metadata_request,
};

/// The holder that answered, if any, and the records of its page.
pub(crate) type FetchedFamily = (Option<NodeId>, Vec<JobRecordFrame>);

/// Asks the holders in order for one page of a family, or of the submission without a digest.
/// The first page with records ends it; a holder that has none, refuses or fails is passed over.
#[derive(Debug, PartialEq)]
pub(crate) struct FetchFamilyOperation {
    holders: Vec<NodeId>,
    frame: Option<Vec<u8>>,
    remaining: Duration,
    asked: usize,
}

impl FetchFamilyOperation {
    pub(crate) fn new(
        placement: PlacementRef,
        holders: Vec<NodeId>,
        family: (SubmissionId, Option<[u8; 32]>),
        deadline: Duration,
    ) -> Self {
        let message = MetadataTransportMessage::ForwardRecordPage {
            placement,
            submission_id: family.0,
            request_digest: family.1,
            cursor: None,
            limit: PageLimit::default(),
            left_in: None,
        };
        let frame = encode_message(&message)
            .inspect_err(|error| warn!(error = %error, "Job record fetch frame does not encode"))
            .ok();
        Self {
            holders,
            frame,
            remaining: deadline,
            asked: 0,
        }
    }

    /// Asks the next holder, or ends with no page when none is left or time ran out.
    fn ask(&mut self) -> Next<FetchedFamily> {
        let (Some(frame), Some(peer)) = (self.frame.as_ref(), self.holders.get(self.asked)) else {
            return Next::Done((None, Vec::new()));
        };
        if self.remaining.is_zero() {
            return Next::Done((None, Vec::new()));
        }
        Next::Call(IoCall::Effect(Box::new(Effect::Net(
            NetEffect::MetadataRequest(Box::new(metadata_request(
                *peer,
                frame.clone(),
                self.remaining,
            ))),
        ))))
    }
}

impl Operation for FetchFamilyOperation {
    type Output = FetchedFamily;
    type Error = LifecycleError;

    fn first(&mut self) -> Result<Next<FetchedFamily>, LifecycleError> {
        Ok(self.ask())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<FetchedFamily>, LifecycleError> {
        let unexpected = || LifecycleError::UnexpectedEvent {
            state: "Fetch".to_string(),
            expected: "metadata answer",
            got: "another result",
        };
        let IoResult::Event(event) = result else {
            return Err(unexpected());
        };
        let Event::Net(NetEvent::MetadataAnswer(answer)) = *event else {
            return Err(unexpected());
        };
        let MetadataAnswer {
            peer,
            elapsed,
            result,
        } = *answer;
        self.remaining = self.remaining.saturating_sub(elapsed);
        self.asked += 1;
        let bytes = match result {
            Ok(bytes) => bytes,
            // The shared deadline passed; no later holder gets a turn.
            Err(PeerRequestError::TimedOut) => return Ok(Next::Done((None, Vec::new()))),
            Err(PeerRequestError::Failed(error) | PeerRequestError::NotSent(error)) => {
                warn!(peer = %peer, error = %error, "Job record fetch failed");
                return Ok(self.ask());
            }
        };
        match decode_message(&bytes) {
            Ok(MetadataTransportMessage::ForwardedRecordPage {
                result: Ok(JobPageReply { page, .. }),
            }) => match page.records().is_empty() && self.asked < self.holders.len() {
                // A new holder may still wait for the records a former one hands over.
                true => Ok(self.ask()),
                false => Ok(Next::Done((Some(peer), page.into_inner()))),
            },
            Ok(MetadataTransportMessage::ForwardedRecordPage {
                result: Err(reason),
            }) => {
                warn!(peer = %peer, reason = ?reason, "Job record holder refused the fetch");
                Ok(self.ask())
            }
            Ok(MetadataTransportMessage::ForwardedWriteUnavailable) => {
                debug!(peer = %peer, "Job record holder is not ready");
                Ok(self.ask())
            }
            Ok(other) => {
                warn!(
                    peer = %peer,
                    reply = aruna_core::metadata::protocol::transport_message_kind(&other),
                    "Unexpected job record fetch reply"
                );
                Ok(self.ask())
            }
            Err(error) => {
                warn!(peer = %peer, error = %error, "Job record fetch reply does not decode");
                Ok(self.ask())
            }
        }
    }
}

/// Fetches one page of a family from its holders and appends its records here, so a node that
/// does not hold the family reads it locally. A failed fetch or append keeps what is here.
#[derive(Debug, PartialEq)]
pub(crate) struct PullFamilyOperation {
    fetch: Option<FetchFamilyOperation>,
    realm_id: RealmId,
    local: NodeId,
    now_ms: u64,
    /// The fetched records still to append and their origin, once the fetch answered.
    appending: Option<(VecDeque<JobRecordFrame>, RecordOrigin)>,
}

type PullNext = Result<Next<()>, IoError>;

impl Operation for PullFamilyOperation {
    type Output = ();
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> PullNext {
        Ok(match self.fetch.take() {
            Some(fetch) => Next::Call(IoCall::child(fetch)),
            None => Next::Done(()),
        })
    }

    fn next(&mut self, result: IoResult) -> PullNext {
        let (frames, origin) = match self.appending.take() {
            None => {
                let fetched = result.child::<FetchedFamily, LifecycleError>()?;
                let (source, frames) = fetched.unwrap_or_default();
                let origin = source.map_or(RecordOrigin::Local, RecordOrigin::Handover);
                (frames.into(), origin)
            }
            Some(appending) => {
                if let Err(error) = result.child::<AppendOutcome, RecordStoreError>()? {
                    warn!(%error, "A pulled job record was not appended");
                }
                appending
            }
        };
        self.append_next(frames, origin)
    }
}

impl PullFamilyOperation {
    /// `None` when this node holds the family, whose records are then current here, or when its
    /// placement is unknown. `turn` names the holder asked first, counted in holder order.
    pub(crate) fn new(
        config: &RealmConfigDocument,
        local: NodeId,
        family: (SubmissionId, Option<[u8; 32]>),
        now_ms: u64,
        turn: usize,
    ) -> Option<Self> {
        let placement = config.family_placement(family.0).ok()?;
        let mut holders = resolve_shard_holders(config, &placement);
        if holders.contains(&local) {
            return None;
        }
        let offset = turn.checked_rem(holders.len()).unwrap_or(0);
        holders.rotate_left(offset);
        holders.truncate(MAX_RECORD_HOLDERS);
        // A former holder answers until it handed everything over, so it is asked last.
        for former in former_holders(config, &placement, local) {
            if !holders.contains(&former.node_id) {
                holders.push(former.node_id);
            }
        }
        Some(Self {
            fetch: Some(FetchFamilyOperation::new(
                placement,
                holders,
                family,
                ASK_DEADLINE,
            )),
            realm_id: config.realm_id,
            local,
            now_ms,
            appending: None,
        })
    }

    fn append_next(
        &mut self,
        mut frames: VecDeque<JobRecordFrame>,
        origin: RecordOrigin,
    ) -> PullNext {
        let Some(record) = frames.pop_front() else {
            return Ok(Next::Done(()));
        };
        let append = AppendRecordOperation::new(AppendRecordConfig {
            realm_id: self.realm_id,
            local_node_id: self.local,
            record,
            local: None,
            origin,
            now_ms: self.now_ms,
        });
        self.appending = Some((frames, origin));
        Ok(Next::Call(IoCall::child(append)))
    }
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod state_machine_tests;
