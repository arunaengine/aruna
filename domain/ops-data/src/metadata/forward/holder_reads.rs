//! Reduces the answers of the holders a routed metadata read asked to one outcome.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::IoCall;
use aruna_core::effects::{Effect, EffectGroup, GroupForm, NetEffect};
#[cfg(test)]
use aruna_core::events::MetadataAnswer;
use aruna_core::events::{Event, GroupResult, NetEvent, PeerRequestError};
use aruna_core::id::NodeId;
use aruna_core::metadata::api::ExportMetadataResult;
use aruna_core::metadata::protocol::MetadataReadError;
use aruna_core::metadata::{
    MetadataError, MetadataMergedRevision, MetadataRawRevision, raw_context_digest,
};
use ulid::Ulid;

/// Holders one routed read asks at a time.
pub const READ_FANOUT_LIMIT: usize = 8;

/// How long one holder may take to answer a routed read.
pub const READ_PEER_TIMEOUT: Duration = Duration::from_secs(2);

/// Whether a failed remote holder answer reflects a peer-attributable network or timeout fault
/// rather than a local missing-handle or frame-validation error.
pub(crate) fn peer_transport_fault(member: &GroupResult) -> bool {
    let GroupResult::Done(event) = member else {
        return false;
    };
    let Event::Net(NetEvent::MetadataAnswer(answer)) = event.as_ref() else {
        return false;
    };
    matches!(
        &answer.result,
        Err(PeerRequestError::TimedOut
            | PeerRequestError::Failed(MetadataError::Backend(_))
            | PeerRequestError::NotSent(MetadataError::Backend(_)))
    )
}

/// Marks remote holders that failed with peer-attributable transport faults as avoided.
pub(crate) fn avoid_holders_call(peers: Vec<NodeId>, now_ms: u64) -> IoCall {
    let members = peers
        .into_iter()
        .map(|node_id| Effect::Net(NetEffect::AvoidHolder { node_id, now_ms }))
        .collect();
    IoCall::Group(EffectGroup {
        members,
        limit: READ_FANOUT_LIMIT,
        form: GroupForm::All { deadline: None },
    })
}

/// The raw revision a device serves from its replica.
pub fn device_raw_revision(
    displayed_jsonld: &str,
    dataset_digest: Option<[u8; 32]>,
    findings: u32,
    winning_event_id: Ulid,
) -> MetadataRawRevision {
    MetadataRawRevision {
        context_digest: raw_context_digest(displayed_jsonld).unwrap_or_default(),
        jsonld: displayed_jsonld.to_string(),
        winning_event_id,
        dataset_digest,
        merged: (findings > 0).then(|| MetadataMergedRevision {
            jsonld: displayed_jsonld.to_string(),
            findings,
        }),
    }
}

/// Any answer is the exact revision that was asked for, so a lagging holder's
/// not-found never outranks a holder that served that revision.
pub fn collect_profile_export(
    responses: Vec<(NodeId, Result<ExportMetadataResult, MetadataReadError>)>,
    holder_count: usize,
    timed_out: bool,
) -> Result<ExportMetadataResult, MetadataReadError> {
    let mut not_found = 0usize;
    let mut success = None;
    let mut auth_error = None;
    let mut unavailable = timed_out;
    for (_, response) in responses {
        match response {
            Ok(export) => {
                success.get_or_insert(export);
            }
            Err(error @ (MetadataReadError::Unauthorized | MetadataReadError::Forbidden)) => {
                auth_error.get_or_insert(error);
            }
            Err(MetadataReadError::NotFound) => not_found += 1,
            Err(
                MetadataReadError::Unavailable
                | MetadataReadError::TooLarge
                | MetadataReadError::Refused,
            ) => unavailable = true,
        }
    }
    let all_not_found = holder_count > 0 && not_found == holder_count;
    match reduce_holder_reads(
        success,
        auth_error,
        all_not_found,
        false,
        unavailable,
        AuthFailure::Unavailable,
    ) {
        ReadDecision::Success(export) => Ok(export),
        ReadDecision::NotFound => Err(MetadataReadError::NotFound),
        ReadDecision::Auth(_) | ReadDecision::Unavailable => Err(MetadataReadError::Unavailable),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthFailure {
    Fatal,
    Unavailable,
}

pub enum ReadDecision<T> {
    Success(T),
    NotFound,
    Auth(MetadataReadError),
    Unavailable,
}

/// Reduces holder answers; `conflict` outranks success and `all_not_found`
/// is only `NotFound` while no holder was unavailable.
pub fn reduce_holder_reads<T>(
    success: Option<T>,
    auth_error: Option<MetadataReadError>,
    all_not_found: bool,
    conflict: bool,
    mut unavailable: bool,
    auth_failure: AuthFailure,
) -> ReadDecision<T> {
    if let Some(error) = auth_error {
        match auth_failure {
            AuthFailure::Fatal => return ReadDecision::Auth(error),
            AuthFailure::Unavailable => unavailable = true,
        }
    }
    if conflict {
        return ReadDecision::Unavailable;
    }
    if let Some(value) = success {
        return ReadDecision::Success(value);
    }
    if all_not_found && !unavailable {
        ReadDecision::NotFound
    } else {
        ReadDecision::Unavailable
    }
}

#[cfg(test)]
pub(crate) fn peer_error_result(peer: NodeId, error: PeerRequestError) -> GroupResult {
    let answer = MetadataAnswer {
        peer,
        elapsed: READ_PEER_TIMEOUT,
        result: Err(error),
    };
    GroupResult::Done(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
        answer,
    )))))
}
