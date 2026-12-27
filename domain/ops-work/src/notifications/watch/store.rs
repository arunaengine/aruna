//! Stores or deletes one watch subscription with its interest marker and replication rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentChange, DocumentChangeKind};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{SYNC_REVISION_KEYSPACE, WATCH_SUBSCRIPTIONS_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::storage_entries::{
    sync_revision_entry, sync_revision_key, watch_delete_entry, watch_write_entry,
};
use aruna_core::structs::execution::notification_watch::{
    WATCH_USER_CAP, WatchAuthorizationBinding, WatchEventMask, WatchSubscription,
    dirty_marker_write, watch_subscription_prefix,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use crate::notifications::unexpected;
use crate::notifications::watch::check::{WatchCheckError, WatchCheckOperation};
use crate::notifications::watch::paths::WatchAuthorization;
use crate::notifications::watch::records::{
    WatchReplication, WatchSubscriptionError, validated_subscription, watch_subscription_target,
    watch_upsert_replication,
};
use aruna_ops_identity::sync::outbox::record::{outbox_write_entry, schedule_drain_effect};

/// Creates or deletes one watch in one transaction with the realm's interest marker and, on the
/// holder, its replication rows, once more after a conflict. The output is whether the store
/// changed: a create under the cap always, a delete only for an existing watch.
#[derive(Debug, PartialEq)]
pub struct StoreWatchOperation {
    change: Change,
    replication: Option<WatchReplication>,
    retried: bool,
}

impl Operation for StoreWatchOperation {
    type Output = bool;
    type Error = WatchSubscriptionError;

    fn first(&mut self) -> Result<Next<Self::Output>, Self::Error> {
        Ok(self.rows())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, Self::Error> {
        match result.child::<bool, WatchSubscriptionError>()? {
            // The changes are stored; a failed schedule waits for the drain's own re-arm.
            Ok(true) if self.replication.is_some() => Ok(Next::Then {
                output: true,
                calls: vec![IoCall::from(schedule_drain_effect())],
            }),
            Ok(changed) => Ok(Next::Done(changed)),
            Err(error) => self.failed(error),
        }
    }
}

impl StoreWatchOperation {
    pub fn create(subscription: WatchSubscription, replication: Option<WatchReplication>) -> Self {
        Self::build(Change::Create(Box::new(subscription)), replication)
    }

    pub fn delete(owner: UserId, watch_id: Ulid, replication: Option<WatchReplication>) -> Self {
        Self::build(Change::Delete { owner, watch_id }, replication)
    }

    fn build(change: Change, replication: Option<WatchReplication>) -> Self {
        Self {
            change,
            replication,
            retried: false,
        }
    }

    /// The rows run as a child, so the drain is scheduled only after their commit.
    fn rows(&self) -> Next<bool> {
        let rows = WatchRowsOperation {
            change: self.change.clone(),
            replication: self.replication.clone(),
            state: RowsState::Count,
            now_ms: 0,
            ids: IdMint::default(),
        };
        Next::Call(IoCall::child(rows))
    }

    /// A first conflict runs the rows once more.
    fn failed(
        &mut self,
        error: WatchSubscriptionError,
    ) -> Result<Next<bool>, WatchSubscriptionError> {
        if error != WatchSubscriptionError::from(IoError::Conflict) {
            return Err(error);
        }
        if !self.retried {
            self.retried = true;
            return Ok(self.rows());
        }
        let name = self.change.name();
        let error = format!("watch subscription {name} conflicted twice");
        Err(WatchSubscriptionError::Storage(error))
    }
}

/// Creates a watch on the holder: the holder checks the owner's READ on the watched path itself,
/// since a proxying peer's assertion is not authority, then stores the watch and its replication.
#[derive(Debug, PartialEq)]
pub struct CreateWatchOperation {
    subscription: WatchSubscription,
    replication: Option<WatchReplication>,
    storing: bool,
}

impl Operation for CreateWatchOperation {
    type Output = WatchSubscription;
    type Error = WatchSubscriptionError;

    fn first(&mut self) -> Result<Next<WatchSubscription>, WatchSubscriptionError> {
        let owner = self.subscription.owner;
        let auth = AuthContext {
            user_id: owner,
            realm_id: owner.realm_id,
            path_restrictions: None,
            session: None,
        };
        let watch = &self.subscription;
        let check = WatchCheckOperation::creation(
            owner.realm_id,
            &auth,
            &watch.path_prefix,
            watch.event_mask,
        );
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<WatchSubscription>, WatchSubscriptionError> {
        if self.storing {
            result.child::<bool, WatchSubscriptionError>()??;
            return Ok(Next::Done(self.subscription.clone()));
        }
        let check = result.child::<WatchAuthorization, WatchCheckError>()?;
        match check.map_err(|error| WatchSubscriptionError::Storage(error.to_string()))? {
            WatchAuthorization::Authorized => {}
            WatchAuthorization::Denied(reason) => {
                return Err(WatchSubscriptionError::Unauthorized(reason.metric_reason()));
            }
            WatchAuthorization::Unavailable(error) => {
                return Err(WatchSubscriptionError::AuthorizationUnavailable(error));
            }
        }
        self.storing = true;
        let store = StoreWatchOperation::create(self.subscription.clone(), self.replication.take());
        Ok(Next::Call(IoCall::child(store)))
    }
}

impl CreateWatchOperation {
    pub fn new(
        (watch_id, outbox_id): (Ulid, Ulid),
        local: aruna_core::id::NodeId,
        owner: UserId,
        (path_prefix, event_mask): (String, WatchEventMask),
        authorization: WatchAuthorizationBinding,
        now_ms: u64,
    ) -> Result<Self, WatchSubscriptionError> {
        let subscription = validated_subscription(
            watch_id,
            owner,
            path_prefix,
            event_mask,
            now_ms,
            authorization,
        )?;
        let replication = watch_upsert_replication((local, outbox_id), &subscription)?;
        Ok(Self {
            subscription,
            replication: Some(replication),
            storing: false,
        })
    }
}

/// The rows of one change in one transaction; the output is whether anything changed.
#[derive(Debug, PartialEq)]
struct WatchRowsOperation {
    change: Change,
    replication: Option<WatchReplication>,
    state: RowsState,
    now_ms: u64,
    ids: IdMint,
}

#[derive(Debug, Default, PartialEq)]
enum RowsState {
    /// Create: counts the owner's watches against the per-user cap.
    #[default]
    Count,
    /// Delete: reads the row so a missing watch changes nothing.
    Read,
    Remove,
    Write,
}

impl Operation for WatchRowsOperation {
    type Output = bool;
    type Error = WatchSubscriptionError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<Self::Output>, Self::Error> {
        let call = match &self.change {
            Change::Create(subscription) => {
                self.state = RowsState::Count;
                IoCall::Page {
                    space: WATCH_SUBSCRIPTIONS_KEYSPACE,
                    prefix: watch_subscription_prefix(subscription.owner),
                    after: None,
                    limit: WATCH_USER_CAP.saturating_add(1),
                }
            }
            Change::Delete { owner, watch_id } => {
                let mut reads = vec![watch_delete_entry(*owner, *watch_id)];
                if self.replication.is_some() {
                    let target = watch_subscription_target(*owner, *watch_id);
                    reads.push((SYNC_REVISION_KEYSPACE, sync_revision_key(&target)));
                }
                self.state = RowsState::Read;
                IoCall::Read(reads)
            }
        };
        Ok(Next::Call(call))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, Self::Error> {
        match (std::mem::take(&mut self.state), result) {
            (RowsState::Count, IoResult::Page { rows, .. }) => {
                if rows.len() >= WATCH_USER_CAP {
                    return Err(WatchSubscriptionError::CapExceeded);
                }
                self.write()
            }
            (RowsState::Read, IoResult::Values(values)) => {
                let mut values = values.into_iter();
                let exists = values.next().flatten().is_some();
                let revision = values.next().flatten();
                if exists {
                    let row = watch_delete_entry(self.change.owner(), self.change.watch_id());
                    self.state = RowsState::Remove;
                    return Ok(Next::Call(IoCall::Delete(vec![row])));
                }
                // A delete on a new holder before the watch replicated still fences a late upsert.
                let tombstoned = revision
                    .as_deref()
                    .and_then(|bytes| postcard::from_bytes::<DocumentChange>(bytes).ok())
                    .is_some_and(|change| change.kind == DocumentChangeKind::Delete);
                let replicate = self.replication.is_some()
                    && !self.change.owner().is_nil()
                    && !self.change.watch_id().is_nil()
                    && !tombstoned;
                if replicate {
                    return self.write();
                }
                Ok(Next::Done(false))
            }
            (RowsState::Remove, IoResult::Done) => self.write(),
            (RowsState::Write, IoResult::Done) => Ok(Next::Done(true)),
            (_, other) => Err(unexpected("a watch row result", &other).into()),
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl WatchRowsOperation {
    fn write(&mut self) -> Result<Next<bool>, WatchSubscriptionError> {
        let generation = self.ids.mint(self.now_ms);
        let writes = self
            .change
            .writes(self.replication.as_ref(), generation)
            .map_err(WatchSubscriptionError::Storage)?;
        self.state = RowsState::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

/// What to store.
#[derive(Clone, Debug, PartialEq)]
enum Change {
    Create(Box<WatchSubscription>),
    Delete { owner: UserId, watch_id: Ulid },
}

impl Change {
    fn owner(&self) -> UserId {
        match self {
            Change::Create(subscription) => subscription.owner,
            Change::Delete { owner, .. } => *owner,
        }
    }

    fn watch_id(&self) -> Ulid {
        match self {
            Change::Create(subscription) => subscription.watch_id,
            Change::Delete { watch_id, .. } => *watch_id,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Change::Create(_) => "create",
            Change::Delete { .. } => "delete",
        }
    }

    /// The rows written with the change: the subscription on create, the interest marker,
    /// and the replication revision and outbox rows on the holder.
    fn writes(
        &self,
        replication: Option<&WatchReplication>,
        generation: Ulid,
    ) -> Result<Vec<(KeySpace, Key, Value)>, String> {
        let mut writes = Vec::with_capacity(4);
        if let Change::Create(subscription) = self {
            writes.push(watch_write_entry(subscription).map_err(|error| error.to_string())?);
        }
        writes.push(dirty_marker_write(self.owner().realm_id, generation));
        if let Some(replication) = replication {
            let target = watch_subscription_target(self.owner(), self.watch_id());
            let revision = sync_revision_entry(&target, &replication.revision)
                .map_err(|error| error.to_string())?;
            let outbox =
                outbox_write_entry(&replication.outbox).map_err(|error| error.to_string())?;
            writes.push(revision);
            writes.push(outbox);
        }
        Ok(writes)
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::tests::notifications::user;
    use aruna_core::structs::execution::notification_watch::{WatchEventKind, WatchEventMask};

    fn subscription() -> WatchSubscription {
        let mask = WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]);
        WatchSubscription::new(
            ulid::Ulid::generate(),
            user(1, 2),
            "meta/x".to_string(),
            mask,
            1_000,
        )
    }

    fn rows(change: Change) -> WatchRowsOperation {
        WatchRowsOperation {
            change,
            replication: None,
            state: RowsState::Count,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn stored(result: Result<bool, WatchSubscriptionError>) -> IoResult {
        IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
    }

    #[test]
    fn missing_delete_calls() {
        let owner = user(1, 2);
        let watch_id = Ulid::from_parts(9, 9);
        let mut rows = rows(Change::Delete { owner, watch_id });
        assert_eq!(
            rows.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        let (space, key) = watch_delete_entry(owner, watch_id);
        assert_eq!(
            rows.first(),
            Ok(Next::Call(IoCall::Read(vec![(space, key)])))
        );
        assert_eq!(
            rows.next(IoResult::Values(vec![None])),
            Ok(Next::Done(false))
        );
    }

    // A holder delete of a watch not yet replicated still writes its delete tombstone and outbox
    // row, while an already tombstoned or nil watch id writes nothing.
    #[test]
    fn missing_delete_replicates() {
        let owner = user(1, 2);
        let watch_id = Ulid::from_parts(9, 9);
        let replication = crate::notifications::watch::records::watch_delete_replication(
            (crate::tests::locations::node_id(1), Ulid::from_parts(9, 8)),
            owner,
            watch_id,
            1_000,
        );
        let target = watch_subscription_target(owner, watch_id);
        let expected_reads = vec![
            watch_delete_entry(owner, watch_id),
            (SYNC_REVISION_KEYSPACE, sync_revision_key(&target)),
        ];
        let mut fresh = WatchRowsOperation {
            replication: Some(replication.clone()),
            ..rows(Change::Delete { owner, watch_id })
        };
        assert_eq!(fresh.first(), Ok(Next::Call(IoCall::Read(expected_reads))));
        let Ok(Next::Call(IoCall::Write(writes))) = fresh.next(IoResult::Values(vec![None, None]))
        else {
            panic!("missing watch writes its delete tombstone and outbox row");
        };
        assert_eq!(writes.len(), 3);
        assert_eq!(fresh.next(IoResult::Done), Ok(Next::Done(true)));

        let tombstone = postcard::to_allocvec(&replication.revision).unwrap().into();
        let mut repeat = WatchRowsOperation {
            replication: Some(replication.clone()),
            ..rows(Change::Delete { owner, watch_id })
        };
        repeat.first().unwrap();
        assert_eq!(
            repeat.next(IoResult::Values(vec![None, Some(tombstone)])),
            Ok(Next::Done(false))
        );

        let mut nil = WatchRowsOperation {
            replication: Some(replication),
            ..rows(Change::Delete {
                owner,
                watch_id: Ulid::nil(),
            })
        };
        nil.first().unwrap();
        assert_eq!(
            nil.next(IoResult::Values(vec![None, None])),
            Ok(Next::Done(false))
        );
    }

    #[test]
    fn cap_reached_refused() {
        let mut rows = rows(Change::Create(Box::new(subscription())));
        rows.first().unwrap();
        let full = (0..WATCH_USER_CAP)
            .map(|at| (Key::from(vec![at as u8]), Value::from(vec![1])))
            .collect();
        let page = IoResult::Page {
            rows: full,
            next: None,
        };
        assert_eq!(rows.next(page), Err(WatchSubscriptionError::CapExceeded));
    }

    #[test]
    fn create_writes_rows() {
        let mut rows = rows(Change::Create(Box::new(subscription())));
        rows.first().unwrap();
        let empty = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        let Ok(Next::Call(IoCall::Write(writes))) = rows.next(empty) else {
            panic!("one write");
        };
        assert_eq!(writes.len(), 2);
        assert_eq!(rows.next(IoResult::Done), Ok(Next::Done(true)));
    }

    #[test]
    fn conflict_runs_twice() {
        let mut store = StoreWatchOperation::create(subscription(), None);
        assert!(matches!(store.first(), Ok(Next::Call(IoCall::Child(_)))));
        let conflict = || stored(Err(IoError::Conflict.into()));
        assert!(matches!(
            store.next(conflict()),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(matches!(
            store.next(conflict()),
            Err(WatchSubscriptionError::Storage(_))
        ));
        let mut capped = StoreWatchOperation::create(subscription(), None);
        capped.first().unwrap();
        let full = stored(Err(WatchSubscriptionError::CapExceeded));
        assert_eq!(capped.next(full), Err(WatchSubscriptionError::CapExceeded));
    }

    #[test]
    fn holder_schedules_drain() {
        let mut store = StoreWatchOperation::create(subscription(), None);
        store.first().unwrap();
        assert_eq!(store.next(stored(Ok(true))), Ok(Next::Done(true)));
        let mut holder = StoreWatchOperation::create(subscription(), None);
        holder.replication = Some(
            crate::notifications::watch::records::watch_delete_replication(
                (crate::tests::locations::node_id(1), Ulid::from_parts(9, 8)),
                user(1, 2),
                Ulid::from_parts(9, 9),
                1_000,
            ),
        );
        holder.first().unwrap();
        assert_eq!(
            holder.next(stored(Ok(true))),
            Ok(Next::Then {
                output: true,
                calls: vec![IoCall::from(schedule_drain_effect())],
            })
        );
    }

    /// The holder checks the owner's READ itself, then stores the watch; a refusal keeps its kind.
    #[test]
    fn create_checks_first() {
        use crate::notifications::watch::paths::WatchAuthorizationDenial;
        use aruna_core::calls::ChildOutcome;
        use aruna_core::structs::execution::notification_watch::watch_resource_path;
        let local = crate::tests::locations::node_id(1);
        let prefix = watch_resource_path(Ulid::from_parts(5, 5), local, "bucket", "");
        let mask = WatchEventMask::from_kinds([WatchEventKind::DataUploaded]);
        let binding = WatchAuthorizationBinding::default();
        let new = || {
            CreateWatchOperation::new(
                (Ulid::from_parts(4, 4), Ulid::from_parts(4, 5)),
                local,
                user(1, 2),
                (prefix.clone(), mask),
                binding.clone(),
                1,
            )
        };
        let mut create = new().expect("a valid watch");
        assert!(matches!(create.first(), Ok(Next::Call(IoCall::Child(_)))));
        let allowed = IoResult::Child(ChildOutcome::new(Ok::<_, WatchCheckError>(
            WatchAuthorization::Authorized,
        )));
        assert!(matches!(
            create.next(allowed),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let stored = IoResult::Child(ChildOutcome::new(Ok::<_, WatchSubscriptionError>(true)));
        let Ok(Next::Done(subscription)) = create.next(stored) else {
            panic!("the stored watch is the output");
        };
        assert_eq!(subscription.path_prefix, prefix);

        let mut denied = new().expect("a valid watch");
        denied.first().unwrap();
        let refused = WatchAuthorization::Denied(WatchAuthorizationDenial::PermissionDenied);
        let refused = IoResult::Child(ChildOutcome::new(Ok::<_, WatchCheckError>(refused)));
        assert!(matches!(
            denied.next(refused),
            Err(WatchSubscriptionError::Unauthorized(_))
        ));
    }
}
