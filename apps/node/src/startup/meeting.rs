//! Lets a migrated node meet the others of its realm at its first start. Together they decide over
//! rights, users and settings, and none of them serves before.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna_api::monitoring::{Readiness, StartWait};
use aruna_core::alpn::Alpn;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::federation::Signed;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, MigratedValue};
use aruna_core::types::Key;
use aruna_ops_identity::migrated::DecisionError;
use aruna_ops_identity::migrated::decide::{NextStep, RealmDecision, next_step};
use aruna_ops_identity::migrated::meet::{DroppedRowsOperation, ReadValueOperation, take_plan};
use aruna_ops_identity::migrated::part::NodePart;
use aruna_p2p::InboundEventHandler;
use aruna_p2p::streams::BiStream;
use aruna_runner::driver::{DriverContext, drive};
use futures_util::future::join_all;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use ulid::Ulid;

/// The wait between two tries to meet.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// How often the log repeats what is still missing.
const REPEAT_AFTER: Duration = Duration::from_secs(60);

/// What one try to meet came to.
enum Meeting {
    Decided(Box<Signed<RealmDecision>>),
    /// These nodes are missing, each with the reason.
    Waits(Vec<(NodeId, String)>),
}

/// Returns once this node holds what its realm decided, or once `stop` was requested. A node that
/// was not migrated just now goes on at once.
pub async fn meet_realm(
    driver_ctx: &Arc<DriverContext>,
    capabilities: &NodeCapabilities,
    readiness: &Readiness,
    stop: &CancellationToken,
) -> Result<(), DecisionError> {
    if !is_open(driver_ctx).await? {
        return Ok(());
    }
    let own = match read_value(driver_ctx, None, MigratedValue::Part).await {
        Ok(Some(bytes)) => NodePart::from_bytes(&bytes)?,
        Ok(None) => {
            return Err(DecisionError(
                "this node was migrated by another version of `aruna-doctor`. Migrate the old folder \
                 again"
                    .to_string(),
            ));
        }
        Err(reason) => return Err(DecisionError(reason)),
    };
    readiness.set_waiting(Some(StartWait::Migrated));
    if let Some(net) = &driver_ctx.net_handle {
        let context = driver_ctx.clone();
        net.set_inbound_handler(Arc::new(MeetingHandler { context }));
    }
    info!("This migrated node serves nobody until all nodes of its realm have met");
    let mut told: Option<(String, Instant)> = None;
    let decision = loop {
        let tried = tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            tried = try_meeting(driver_ctx, &own, capabilities) => tried,
        };
        let (line, is_fault) = match tried {
            Ok(Meeting::Decided(decision)) => break decision,
            Ok(Meeting::Waits(missing)) => {
                let missing = missing.iter();
                let missing = missing.map(|(node, reason)| format!("node {node}: {reason}"));
                (missing.collect::<Vec<_>>().join("; "), false)
            }
            Err(error) => (error.to_string(), true),
        };
        let is_known = (told.as_ref())
            .is_some_and(|(known, at)| *known == line && at.elapsed() < REPEAT_AFTER);
        if !is_known {
            match is_fault {
                true => error!(reason = %line, "The migrated realm cannot decide"),
                false => warn!(missing = %line, "This migrated node waits for its realm"),
            }
            told = Some((line, Instant::now()));
        }
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = tokio::time::sleep(RETRY_AFTER) => {}
        }
    };
    take_decision(driver_ctx, &decision, &own).await?;
    for line in &decision.payload.report {
        info!(line, "Decided for the migrated realm");
    }
    let (documents, nodes) = (
        decision.payload.events.len(),
        decision.payload.members.len(),
    );
    info!(
        documents,
        nodes, "The migrated realm has decided, and this node goes on"
    );
    readiness.set_waiting(None);
    Ok(())
}

/// Asks the other nodes for what is missing, and decides if that is up to this node.
async fn try_meeting(
    driver_ctx: &Arc<DriverContext>,
    own: &NodePart,
    capabilities: &NodeCapabilities,
) -> Result<Meeting, DecisionError> {
    let mut parts = vec![own.clone()];
    loop {
        let missing = match next_step(&parts, own.node_id)? {
            NextStep::Ask(first) => {
                let answer = read_value(driver_ctx, Some(first), MigratedValue::Decision).await;
                return Ok(match answer {
                    Ok(Some(bytes)) => Meeting::Decided(Box::new(
                        postcard::from_bytes(&bytes)
                            .map_err(|error| DecisionError(error.to_string()))?,
                    )),
                    Ok(None) => {
                        let reason = "has not decided for the realm yet".to_string();
                        Meeting::Waits(vec![(first, reason)])
                    }
                    Err(reason) => Meeting::Waits(vec![(first, reason)]),
                });
            }
            NextStep::Gather(missing) => missing,
            NextStep::Decide => {
                // It takes a while in a large realm, but this node does nothing else yet.
                let decided =
                    RealmDecision::of(parts, (own.node_id, capabilities), Ulid::generate)?;
                return Ok(Meeting::Decided(Box::new(decided)));
            }
        };
        let asked = missing.into_iter().map(|peer| async move {
            let answer = read_value(driver_ctx, Some(peer), MigratedValue::Part).await;
            (peer, answer)
        });
        let mut silent = Vec::new();
        for (peer, answer) in join_all(asked).await {
            match answer {
                Ok(Some(bytes)) => {
                    let part = NodePart::from_bytes(&bytes)?;
                    if part.node_id != peer {
                        return Err(DecisionError(format!(
                            "node {peer} sent the part of another"
                        )));
                    }
                    parts.push(part);
                }
                Ok(None) => silent.push((peer, "is not migrated yet".to_string())),
                Err(reason) => silent.push((peer, reason)),
            }
        }
        if !silent.is_empty() {
            return Ok(Meeting::Waits(silent));
        }
    }
}

/// Writes the decision into this node in one transaction, which also ends the meeting for it.
async fn take_decision(
    driver_ctx: &DriverContext,
    decision: &Signed<RealmDecision>,
    own: &NodePart,
) -> Result<(), DecisionError> {
    let failed = |error: &dyn std::fmt::Display| DecisionError(error.to_string());
    let dropped = DroppedRowsOperation::new(&decision.payload.dropped);
    let found = drive(dropped, driver_ctx).await;
    let found = found.map_err(|error| failed(&error))?;
    let plan = take_plan(decision, own, found, Ulid::generate)?;
    let taken = drive(PlanOperation::new(plan), driver_ctx).await;
    taken.map_err(|error| failed(&error))
}

async fn is_open(driver_ctx: &DriverContext) -> Result<bool, DecisionError> {
    let read = StorageEffect::Read {
        key_space: NODE_STATE_KEYSPACE,
        key: Key::from(MIGRATION_ROW),
        txn_id: None,
    };
    match driver_ctx.storage_handle.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value.is_some()),
        other => Err(DecisionError(format!(
            "the node state is unreadable: {other:?}"
        ))),
    }
}

async fn read_value(
    driver_ctx: &DriverContext,
    peer: Option<NodeId>,
    value: MigratedValue,
) -> Result<Option<Vec<u8>>, String> {
    let read = drive(ReadValueOperation::new(peer, value), driver_ctx).await;
    read.map_err(|error| error.to_string())?
}

/// Answers the other nodes of the realm only what the meeting needs. Every other request ends
/// without an answer, as with a node that is off.
struct MeetingHandler {
    context: Arc<DriverContext>,
}

#[async_trait::async_trait]
impl InboundEventHandler for MeetingHandler {
    async fn handle_incoming_stream(&self, alpn: Alpn, stream: BiStream, node_id: NodeId) {
        if alpn == Alpn::Shard {
            crate::peer_frames::serve_page(&self.context, stream, node_id).await;
        }
    }
}
