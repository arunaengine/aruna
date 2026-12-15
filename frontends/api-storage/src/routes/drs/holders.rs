//! Chooses the holder that serves a distributed object and redirects a download to it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::resolve::owner_origin;
use super::{DrsError, ResolvedObject, drs_error, encode_component};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::storage::distribution::ticket::{SignedTicket, TICKET_QUERY};
use aruna_ops_data::distribution::ticket::{TicketInput, unsigned_ticket};
use aruna_ops_data::holder_choice::PickHolderOperation;
use aruna_runner::driver::{DriverContext, drive};
use axum::body::Body;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Points the access URL of a distributed object at the holder chosen to serve it.
pub(super) async fn pin_holder(state: &ServerState, resolved: &mut ResolvedObject) {
    if let Some(node_id) = chosen_holder(state, resolved).await
        && let Ok(Some(origin)) = owner_origin(state, node_id).await
    {
        resolved.pinned = Some(origin);
    }
}

/// The node that serves a distributed object instead of this one, of two fresh holders the one
/// with more free download slots; this node counts when it keeps the bytes. `None` serves here.
pub(super) async fn chosen_holder(
    state: &ServerState,
    resolved: &ResolvedObject,
) -> Option<aruna_core::id::NodeId> {
    if resolved.holders.is_empty() {
        return None;
    }
    let local = state.get_node_id();
    let candidates: Vec<_> = resolved
        .holders
        .iter()
        .copied()
        .filter(|node_id| *node_id != local || resolved.location.is_some())
        .collect();
    let choice = PickHolderOperation::new(&candidates, unix_timestamp_millis());
    let chosen = drive(choice, state.get_ctx().as_ref()).await.ok().flatten();
    chosen
        .map(|chosen| chosen.node_id)
        .filter(|node_id| *node_id != local)
}

/// A redirect would drop a credential no ticket can carry, so the caller gets the holder's
/// pinned URL to request with the same credential instead.
pub(super) async fn holder_hint(
    state: &ServerState,
    node_id: aruna_core::id::NodeId,
    object_id: &str,
) -> Response {
    match pinned_url(state, node_id, object_id).await {
        Some(url) => drs_error(
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "node {node_id} serves this object; a redirect cannot carry this credential, \
                 so request {url} with it"
            ),
        ),
        None => DrsError::unavailable().into_response(),
    }
}

/// A temporary, uncached redirect to `node_id`'s pinned download URL, with a ticket when the
/// caller is authenticated. The URL is never logged.
pub(super) async fn holder_redirect(
    state: &ServerState,
    node_id: aruna_core::id::NodeId,
    object_id: &str,
    ticket: Option<TicketInput>,
) -> Response {
    let Some(mut url) = pinned_url(state, node_id, object_id).await else {
        return DrsError::unavailable().into_response();
    };
    if let Some(input) = ticket {
        let signed = issue_ticket(&state.get_ctx(), input, unix_timestamp_millis() / 1000);
        let Some(encoded) = signed.and_then(|signed| signed.encode().ok()) else {
            return DrsError::unavailable().into_response();
        };
        url.push_str(&format!("&{TICKET_QUERY}={encoded}"));
    }
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    let Ok(location) = http::HeaderValue::from_str(&url) else {
        return DrsError::unavailable().into_response();
    };
    let headers = response.headers_mut();
    headers.insert(http::header::LOCATION, location);
    headers.insert(
        http::header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    response
}

/// Signs a ticket for one redirect with this node's key; `now` is Unix seconds.
pub(super) fn issue_ticket(
    context: &DriverContext,
    input: TicketInput,
    now: u64,
) -> Option<SignedTicket> {
    let net = context.net_handle.as_ref()?;
    let ticket = unsigned_ticket(
        (net.node_id(), *net.realm_id()),
        input,
        (now, rand::random()),
    );
    let bytes = ticket.signing_bytes().ok()?;
    Some(SignedTicket {
        signature: net.sign(&bytes),
        ticket,
    })
}

/// The pinned download URL of `object_id` on `node_id`.
async fn pinned_url(
    state: &ServerState,
    node_id: aruna_core::id::NodeId,
    object_id: &str,
) -> Option<String> {
    let origin = owner_origin(state, node_id).await.ok()??;
    Some(format!(
        "{origin}/api/v1/ga4gh/drs/v1/download?object_id={}&here=true",
        encode_component(object_id)
    ))
}
