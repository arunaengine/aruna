//! Takes the backend hold of an operation scope; children of the holder run under it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id::NodeId;
use aruna_core::operation::HoldScope;
use std::future::Future;

use super::DriverContext;

/// Waits for the backend hold of `scope`; the run keeps it until it returns or is dropped. A
/// node without the backend that owns the scope has nothing to exclude.
pub(super) async fn take_hold(
    context: &DriverContext,
    scope: Option<HoldScope>,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let scope = scope?;
    if HELD.try_with(|held| held.contains(&scope)).unwrap_or(false) {
        return None;
    }
    match scope {
        HoldScope::DocumentReconcile => Some(context.net_handle.as_ref()?.hold_reconcile().await),
        HoldScope::DocumentWrite(document_id) => Some(
            context
                .graph_handle
                .as_ref()?
                .hold_document(document_id)
                .await,
        ),
        HoldScope::GitRepository(document_id) => {
            Some(context.blob_handle.as_ref()?.git()?.lock(document_id).await)
        }
        scope => Some(local_hold(context.node_id(), scope).lock_owned().await),
    }
}

tokio::task_local! {
    /// The scopes the runs of this task hold. A child of a holder runs under that hold, as the
    /// helpers of an async function ran under its lock, instead of waiting for it forever.
    static HELD: Vec<HoldScope>;
}

/// Runs `effects` with `scope` marked as held, so the children it drives do not wait for it.
pub(super) async fn holding<F: Future>(scope: Option<HoldScope>, effects: F) -> F::Output {
    let mut held = HELD.try_with(Clone::clone).unwrap_or_default();
    match scope {
        Some(scope) if !held.contains(&scope) => {
            held.push(scope);
            HELD.scope(held, effects).await
        }
        _ => effects.await,
    }
}

/// Whether the runs of this task hold no scope.
pub(super) fn holds_nothing() -> bool {
    HELD.try_with(Vec::is_empty).unwrap_or(true)
}

/// The lock of a scope no backend owns, for each node of the process. A lock only the table still
/// references guards nothing, so a new scope first drops those, which keeps them from piling up.
pub(super) fn local_hold(
    node: Option<NodeId>,
    scope: HoldScope,
) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    type Lock = std::sync::Arc<tokio::sync::Mutex<()>>;
    type Holds = std::collections::HashMap<(Option<NodeId>, HoldScope), Lock>;
    static HOLDS: std::sync::LazyLock<std::sync::Mutex<Holds>> =
        std::sync::LazyLock::new(Default::default);
    let mut holds = HOLDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let scope = (node, scope);
    if !holds.contains_key(&scope) {
        holds.retain(|_, lock| std::sync::Arc::strong_count(lock) > 1);
    }
    holds.entry(scope).or_default().clone()
}
