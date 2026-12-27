//! Lets a migrated node meet the others of its realm at its first start. Together they decide over
//! rights, users and settings, and none of them serves before.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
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
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, MigratedValue, PageError};
use aruna_core::types::Key;
use aruna_ops_identity::migrated::DecisionError;
use aruna_ops_identity::migrated::decide::{NextStep, RealmDecision, next_step};
use aruna_ops_identity::migrated::meet::{
    DroppedRowsOperation, ReadValueOperation, gone_nodes, take_plan,
};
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
/// How long after the word that nothing is decided yet a decision counts as new.
const NEW_WITHIN: Duration = Duration::from_secs(30);
/// How often the log repeats what is still missing.
const REPEAT_AFTER: Duration = Duration::from_secs(60);

/// What one try to meet came to.
enum Meeting {
    /// The decision, and whether others may have gone on with it some time ago.
    Decided(Box<Signed<RealmDecision>>, bool),
    Waits(Vec<Missing>),
}

/// A node that this one waits for.
struct Missing {
    node_id: NodeId,
    reason: String,
    /// Whether it gave no answer at all.
    is_silent: bool,
}

/// Returns once this node holds what its realm decided, or once `stop` was requested. A node that
/// was not migrated just now goes on at once.
pub async fn meet_realm(
    driver_ctx: &Arc<DriverContext>,
    capabilities: &NodeCapabilities,
    readiness: &Readiness,
    stop: &CancellationToken,
) -> Result<(), DecisionError> {
    let Some(without) = open_meeting(driver_ctx).await? else {
        return Ok(());
    };
    let own = match read_value(driver_ctx, None, MigratedValue::Part).await {
        Ok(Some(bytes)) => NodePart::from_bytes(&bytes)?,
        Ok(None) => {
            return Err(DecisionError(
                "this node was migrated by another version of `aruna-doctor`. Migrate the old folder \
                 again"
                    .to_string(),
            ));
        }
        Err(error) => return Err(DecisionError(error.to_string())),
    };
    let waits = |reason: &str| Some(StartWait::Migrated(reason.to_string()));
    readiness.set_waiting(waits("it asks the other nodes"));
    if let Some(net) = &driver_ctx.net_handle {
        let context = driver_ctx.clone();
        net.set_inbound_handler(Arc::new(MeetingHandler { context }));
    }
    info!("This migrated node serves nobody until all nodes of its realm have met");
    let mut told: Option<(String, Instant)> = None;
    let mut undecided = None;
    let (decision, is_late) = loop {
        let tried = tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            tried = try_meeting(driver_ctx, &own, &without, capabilities, &mut undecided) => tried,
        };
        // The network words the same silence in different ways, which is no news.
        let (line, news, is_fault) = match tried {
            Ok(Meeting::Decided(decision, is_late)) => break (decision, is_late),
            Ok(Meeting::Waits(missing)) => {
                let named = missing.iter().map(|one| (one.node_id, one.is_silent));
                let news = format!("{:?}", named.collect::<Vec<_>>());
                (missing_line(&missing), news, false)
            }
            Err(error) => (error.to_string(), error.to_string(), true),
        };
        readiness.set_waiting(waits(&line));
        let is_known = (told.as_ref())
            .is_some_and(|(known, at)| *known == news && at.elapsed() < REPEAT_AFTER);
        if !is_known {
            match is_fault {
                true => error!(reason = %line, "The migrated realm cannot decide"),
                false => warn!(missing = %line, "This migrated node waits for its realm"),
            }
            told = Some((news, Instant::now()));
        }
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = tokio::time::sleep(RETRY_AFTER) => {}
        }
    };
    take_decision(driver_ctx, &decision, &own, is_late).await?;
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

/// What the log and `/readyz` say about these nodes, with the way out if one never comes back.
fn missing_line(missing: &[Missing]) -> String {
    let told = |one: &Missing| format!("node {} {}", one.node_id, one.reason);
    let mut line = missing.iter().map(told).collect::<Vec<_>>().join("; ");
    let silent = missing.iter().filter(|one| one.is_silent);
    let options: String = silent
        .map(|one| format!(" --without {}", one.node_id))
        .collect();
    if !options.is_empty() {
        line.push_str(&format!(
            ". Start it. Only if it is gone for good, stop this node and run \
             `aruna-doctor migrate{options}` here"
        ));
    }
    line
}

/// Asks the other nodes for what is missing, and decides if that is up to this node. It goes on
/// without a node of `without` that does not answer. `undecided` is the last time at which the node
/// that decides had not done so.
async fn try_meeting(
    driver_ctx: &Arc<DriverContext>,
    own: &NodePart,
    without: &BTreeSet<NodeId>,
    capabilities: &NodeCapabilities,
    undecided: &mut Option<Instant>,
) -> Result<Meeting, DecisionError> {
    let mut parts = vec![own.clone()];
    let mut gone = BTreeSet::new();
    let answers = |node_id, reason: &str| Missing {
        node_id,
        reason: reason.to_string(),
        is_silent: false,
    };
    let failed = |node_id, error: PageError| match error {
        PageError::Silent(reason) => Missing {
            node_id,
            reason: format!("does not answer ({reason})"),
            is_silent: true,
        },
        PageError::Refused(reason) => answers(node_id, &format!("is there, but: {reason}")),
    };
    loop {
        let missing = match next_step(&parts, &gone, own.node_id)? {
            NextStep::Ask(first) => {
                let answer = read_value(driver_ctx, Some(first), MigratedValue::Decision).await;
                return Ok(match answer {
                    Ok(Some(bytes)) => {
                        let is_new = undecided.is_some_and(|at| at.elapsed() < NEW_WITHIN);
                        decided(&bytes, !is_new)?
                    }
                    Ok(None) => {
                        *undecided = Some(Instant::now());
                        let reason = "has not decided for the realm yet, see its log";
                        Meeting::Waits(vec![answers(first, reason)])
                    }
                    Err(PageError::Silent(_)) if without.contains(&first) => {
                        gone.insert(first);
                        continue;
                    }
                    Err(error) => Meeting::Waits(vec![failed(first, error)]),
                });
            }
            NextStep::Gather(missing) => missing,
            NextStep::Decide => {
                // It takes a while in a large realm, but this node does nothing else yet.
                let decided =
                    RealmDecision::of(parts, &gone, (own.node_id, capabilities), Ulid::generate)?;
                return Ok(Meeting::Decided(Box::new(decided), false));
            }
        };
        let asked = missing.into_iter().map(|peer| async move {
            let answer = read_value(driver_ctx, Some(peer), MigratedValue::Part).await;
            (peer, answer)
        });
        let mut waits = Vec::new();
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
                Ok(None) => {
                    // It may hold a decision whose author is gone.
                    let kept = read_value(driver_ctx, Some(peer), MigratedValue::Decision).await;
                    if let Ok(Some(bytes)) = kept {
                        return decided(&bytes, true);
                    }
                    waits.push(answers(peer, "is not migrated yet"));
                }
                Err(PageError::Silent(_)) if without.contains(&peer) => {
                    gone.insert(peer);
                }
                Err(error) => waits.push(failed(peer, error)),
            }
        }
        if !waits.is_empty() {
            return Ok(Meeting::Waits(waits));
        }
    }
}

fn decided(bytes: &[u8], is_late: bool) -> Result<Meeting, DecisionError> {
    let decision = postcard::from_bytes(bytes).map_err(|error| DecisionError(error.to_string()))?;
    Ok(Meeting::Decided(Box::new(decision), is_late))
}

/// Writes the decision into this node in one transaction, which also ends the meeting for it.
async fn take_decision(
    driver_ctx: &DriverContext,
    decision: &Signed<RealmDecision>,
    own: &NodePart,
    is_late: bool,
) -> Result<(), DecisionError> {
    let failed = |error: &dyn std::fmt::Display| DecisionError(error.to_string());
    let dropped = DroppedRowsOperation::new(&decision.payload.dropped);
    let found = drive(dropped, driver_ctx).await;
    let found = found.map_err(|error| failed(&error))?;
    let plan = take_plan(decision, own, found, is_late, Ulid::generate)?;
    let taken = drive(PlanOperation::new(plan), driver_ctx).await;
    taken.map_err(|error| failed(&error))
}

/// The nodes that somebody named as gone for good, or nothing if this node has met its realm.
async fn open_meeting(
    driver_ctx: &DriverContext,
) -> Result<Option<BTreeSet<NodeId>>, DecisionError> {
    let read = StorageEffect::Read {
        key_space: NODE_STATE_KEYSPACE,
        key: Key::from(MIGRATION_ROW),
        txn_id: None,
    };
    match driver_ctx.storage_handle.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            value.map(|row| gone_nodes(&row)).transpose()
        }
        other => Err(DecisionError(format!(
            "the node state is unreadable: {other:?}"
        ))),
    }
}

async fn read_value(
    driver_ctx: &DriverContext,
    peer: Option<NodeId>,
    value: MigratedValue,
) -> Result<Option<Vec<u8>>, PageError> {
    let read = drive(ReadValueOperation::new(peer, value), driver_ctx).await;
    read.map_err(|error| PageError::Refused(error.to_string()))?
}

/// Answers the other nodes of the realm only what the meeting needs. Every other request ends
/// without an answer, as with a node that is off.
pub struct MeetingHandler {
    pub context: Arc<DriverContext>,
}

#[async_trait::async_trait]
impl InboundEventHandler for MeetingHandler {
    async fn handle_incoming_stream(&self, alpn: Alpn, stream: BiStream, node_id: NodeId) {
        if alpn == Alpn::Shard {
            crate::peer_frames::serve_page(&self.context, stream, node_id).await;
        }
    }
}
