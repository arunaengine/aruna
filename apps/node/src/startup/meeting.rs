//! Lets a migrated node meet the others of its realm at its first start. Together they decide over
//! rights, users and settings, and none of them serves before.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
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
use aruna_core::structs::identity::node_layout::{
    MIGRATION_ROW, MigratedValue, PageError, ValuePage,
};
use aruna_core::types::Key;
use aruna_ops_identity::migrated::DecisionError;
use aruna_ops_identity::migrated::decide::{NextStep, RealmDecision, next_step, remaining_nodes};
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
/// How long a node that somebody named as gone for good has to be silent before it counts as that.
const SILENT_FOR: Duration = Duration::from_secs(60);
/// How often the log repeats what is still missing.
const REPEAT_AFTER: Duration = Duration::from_secs(60);

/// What one try to meet came to.
enum Meeting {
    /// The decision, and for how many milliseconds the realm has gone on with it.
    Decided(Box<Signed<RealmDecision>>, u64),
    Waits(Vec<Missing>),
}

/// A node that this one waits for.
struct Missing {
    node_id: NodeId,
    reason: String,
    /// Whether it gave no answer at all, and nobody named it as gone for good.
    is_silent: bool,
}

/// The nodes that somebody named as gone for good. Nothing else tells a dead node from a slow one, so
/// it counts only after a long silence and never once it has answered: a node that its realm left out
/// would open a second realm otherwise.
struct Lost {
    named: BTreeSet<NodeId>,
    silent_since: BTreeMap<NodeId, Instant>,
    heard: BTreeSet<NodeId>,
}

impl Lost {
    /// Takes in what `node` answered. Says whether it is gone.
    fn is_gone<T>(&mut self, node: NodeId, answer: &Result<T, PageError>) -> bool {
        match answer {
            Err(PageError::Silent(_)) => {}
            Err(PageError::Local(_)) => return false,
            _ => {
                self.heard.insert(node);
                return false;
            }
        }
        let since = self.silent_since.entry(node).or_insert_with(Instant::now);
        self.named.contains(&node) && !self.heard.contains(&node) && since.elapsed() >= SILENT_FOR
    }

    fn missing(&self, node_id: NodeId, error: PageError) -> Missing {
        let is_silent = matches!(error, PageError::Silent(_));
        let reason = match (is_silent, self.heard.contains(&node_id)) {
            _ if matches!(error, PageError::Local(_)) => format!("cannot be asked now ({error})"),
            (false, _) => format!("is there, but: {error}"),
            (true, true) => format!("answered before and does not now ({error})"),
            (true, false) => format!("does not answer ({error})"),
        };
        let is_named = self.named.contains(&node_id);
        Missing {
            node_id,
            reason: match is_silent && is_named {
                true => format!("{reason}, though it is named as gone"),
                false => reason,
            },
            is_silent: is_silent && !is_named,
        }
    }
}

/// Returns once this node holds what its realm decided, or once `stop` was requested. A node that
/// was not migrated just now goes on at once.
pub async fn meet_realm(
    driver_ctx: &Arc<DriverContext>,
    capabilities: &NodeCapabilities,
    readiness: &Readiness,
    stop: &CancellationToken,
) -> Result<(), DecisionError> {
    let Some(named) = open_meeting(driver_ctx).await? else {
        return Ok(());
    };
    let mut lost = Lost {
        named,
        silent_since: BTreeMap::new(),
        heard: BTreeSet::new(),
    };
    let own = match read_value(driver_ctx, None, MigratedValue::Part).await {
        Ok(Some(part)) => NodePart::from_bytes(&part.bytes)?,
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
    let (decision, age_ms) = loop {
        let tried = tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            tried = try_meeting(driver_ctx, &own, &mut lost, capabilities) => tried,
        };
        // The network words the same silence in different ways, which is no news.
        let (line, news, is_fault) = match tried {
            Ok(Meeting::Decided(decision, age_ms)) => break (decision, age_ms),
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
    take_decision(driver_ctx, &decision, &own, age_ms).await?;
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
            ". Start it. Only if it is switched off for good, stop this node and run \
             `aruna-doctor migrate{options}` here"
        ));
    }
    line
}

/// Asks the other nodes for what is missing, and decides if that is up to this node. It goes on
/// without a `lost` one.
async fn try_meeting(
    driver_ctx: &Arc<DriverContext>,
    own: &NodePart,
    lost: &mut Lost,
    capabilities: &NodeCapabilities,
) -> Result<Meeting, DecisionError> {
    let mut parts = vec![own.clone()];
    let mut gone = BTreeSet::new();
    let answers = |node_id, reason: &str| Missing {
        node_id,
        reason: reason.to_string(),
        is_silent: false,
    };
    loop {
        if !gone.is_empty() {
            // The one that is gone may have decided, and another one took it.
            for peer in remaining_nodes(&parts, &gone, own.node_id)? {
                let kept = read_value(driver_ctx, Some(peer), MigratedValue::Decision).await;
                // A refusal here is an answer like any other.
                lost.is_gone(peer, &kept);
                if let Ok(Some(kept)) = kept {
                    return decided(&kept);
                }
            }
        }
        let missing = match next_step(&parts, &gone, own.node_id)? {
            NextStep::Ask(first) => {
                let answer = read_value(driver_ctx, Some(first), MigratedValue::Decision).await;
                if lost.is_gone(first, &answer) {
                    gone.insert(first);
                    continue;
                }
                return Ok(match answer {
                    Ok(Some(made)) => decided(&made)?,
                    Ok(None) => {
                        let reason = "has not decided for the realm yet, see its log";
                        Meeting::Waits(vec![answers(first, reason)])
                    }
                    Err(error) => Meeting::Waits(vec![lost.missing(first, error)]),
                });
            }
            NextStep::Gather(missing) => missing,
            NextStep::Decide => {
                // It takes a while in a large realm, but this node does nothing else yet.
                let decided =
                    RealmDecision::of(parts, &gone, (own.node_id, capabilities), Ulid::generate)?;
                return Ok(Meeting::Decided(Box::new(decided), 0));
            }
        };
        let asked = missing.into_iter().map(|peer| async move {
            let answer = read_value(driver_ctx, Some(peer), MigratedValue::Part).await;
            (peer, answer)
        });
        let mut waits = Vec::new();
        for (peer, answer) in join_all(asked).await {
            if lost.is_gone(peer, &answer) {
                gone.insert(peer);
                continue;
            }
            match answer {
                Ok(Some(part)) => {
                    let part = NodePart::from_bytes(&part.bytes)?;
                    if part.node_id != peer {
                        return Err(DecisionError(format!(
                            "node {peer} sent the part of another"
                        )));
                    }
                    parts.push(part);
                }
                Ok(None) => {
                    // It may hold the decision of an earlier migration of this node.
                    let kept = read_value(driver_ctx, Some(peer), MigratedValue::Decision).await;
                    if let Ok(Some(kept)) = kept {
                        return decided(&kept);
                    }
                    waits.push(answers(peer, "is not migrated yet"));
                }
                Err(error) => waits.push(lost.missing(peer, error)),
            }
        }
        if !waits.is_empty() {
            return Ok(Meeting::Waits(waits));
        }
    }
}

fn decided(made: &ValuePage) -> Result<Meeting, DecisionError> {
    let decision = postcard::from_bytes(&made.bytes);
    let decision = decision.map_err(|error| DecisionError(error.to_string()))?;
    Ok(Meeting::Decided(Box::new(decision), made.age_ms))
}

/// Writes the decision into this node in one transaction, which also ends the meeting for it.
async fn take_decision(
    driver_ctx: &DriverContext,
    decision: &Signed<RealmDecision>,
    own: &NodePart,
    age_ms: u64,
) -> Result<(), DecisionError> {
    let failed = |error: &dyn std::fmt::Display| DecisionError(error.to_string());
    let dropped = DroppedRowsOperation::new(&decision.payload.dropped);
    let found = drive(dropped, driver_ctx).await;
    let found = found.map_err(|error| failed(&error))?;
    let times = (aruna_clock::unix_timestamp_millis(), age_ms);
    let plan = take_plan(decision, own, found, times, Ulid::generate)?;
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
) -> Result<Option<ValuePage>, PageError> {
    let read = drive(ReadValueOperation::new(peer, value), driver_ctx).await;
    read.map_err(|error| PageError::Local(error.to_string()))?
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

#[cfg(test)]
mod tests {
    use super::*;

    // A server that its realm left out must not take running ones for gone, whatever it was told.
    #[test]
    fn answers_end_silence() {
        let node = |seed| iroh::SecretKey::from_bytes(&[seed; 32]).public();
        let long_ago = Instant::now().checked_sub(2 * SILENT_FOR);
        let mut lost = Lost {
            named: BTreeSet::from([node(1), node(2)]),
            silent_since: BTreeMap::new(),
            heard: BTreeSet::new(),
        };
        let silent: Result<(), _> = Err(PageError::Silent("timed out".to_string()));
        assert!(
            !lost.is_gone(node(1), &silent),
            "one slow answer is no long silence"
        );
        for seed in 1..=3 {
            lost.silent_since.insert(node(seed), long_ago.unwrap());
        }
        assert!(!lost.is_gone(node(3), &silent), "nobody named it");
        // Trouble of this node itself is neither silence nor an answer.
        let local: Result<(), _> = Err(PageError::Local("no connection left".to_string()));
        assert!(!lost.is_gone(node(1), &local) && lost.is_gone(node(1), &silent));
        assert!(!lost.is_gone::<()>(node(2), &Err(PageError::NoMember)));
        assert!(
            !lost.is_gone(node(2), &silent),
            "it runs, as it refused before"
        );
    }
}
