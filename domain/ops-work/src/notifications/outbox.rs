//! Drains the notification outbox: delivers each record to its recipient's inbox holder, here or
//! on a peer, and deletes the delivered rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::events::{Event, NetEvent, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{NOTIFICATION_OUTBOX_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::notification::{
    InboxWriteOutcome, NotificationClass, NotificationOutboxRecord, NotificationRecord,
    TRANSIENT_USER_CAP,
};
use aruna_core::structs::execution::notification::{
    NotificationRequest, NotificationTransportMessage,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use tracing::warn;

use crate::notifications::enqueue::{EnqueueDeliveriesOperation, EnqueueError};
use crate::notifications::inbox::{InboxError, UpsertInboxOperation};
use crate::notifications::placement::resolve_inbox_holder;
use crate::notifications::{unexpected, unexpected_event};

pub const OUTBOX_BATCH_SIZE: usize = 512;
pub const DELIVERY_RETRY_AFTER: Duration = Duration::from_secs(30);
pub(crate) const OUTBOX_RETENTION_MS: u64 = 48 * 60 * 60 * 1000;

type Turn = Result<Next<Option<Duration>>, IoError>;

/// One drain run outside any transaction, page by page, so a dead holder hides no healthy record.
/// Local records go to the inbox, others to their holder once per run; rows stay until
/// delivered, expired ones are dropped. The output is when the drain runs again.
#[derive(Clone, Debug, PartialEq)]
pub struct DrainOutboxOperation {
    local: Option<NodeId>,
    now_ms: u64,
    state: DrainState,
    start_after: Option<Key>,
    configs: BTreeMap<RealmId, Option<RealmConfigDocument>>,
    failed_holders: BTreeSet<NodeId>,
    retry: bool,
    page: Page,
}

#[derive(Clone, Debug, Default, PartialEq)]
enum DrainState {
    #[default]
    Page,
    Expire,
    Configs {
        realms: Vec<RealmId>,
    },
    Upsert,
    Wake {
        held: Vec<NotificationRecord>,
    },
    Enqueue,
    DeleteLocal,
    Remote {
        holder: NodeId,
        records: Vec<NotificationRecord>,
        keys: Vec<Key>,
    },
    DeleteRemote,
    Head,
}

/// One page of outbox rows on its way to the holders.
#[derive(Clone, Debug, Default, PartialEq)]
struct Page {
    has_more: bool,
    records: Vec<(Key, NotificationOutboxRecord)>,
    local: Vec<(Key, NotificationRecord)>,
    /// Held local records by realm, each queued against its own realm config.
    held: VecDeque<(RealmId, Vec<NotificationRecord>)>,
    /// Whether a realm's queue failed, so the local rows stay for the next run.
    unqueued: bool,
    remote: VecDeque<(NodeId, Vec<NotificationRecord>, Vec<Key>)>,
}

impl Operation for DrainOutboxOperation {
    type Output = Option<Duration>;
    type Error = IoError;

    /// A row is written once and goes only after its delivery is stored, which may repeat.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn {
        if self.local.is_none() {
            warn!("Cannot drain notification outbox without net handle");
            return Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)));
        }
        self.read_page()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match (std::mem::take(&mut self.state), result) {
            (DrainState::Page, IoResult::Page { rows, .. }) => self.page_read(rows),
            (DrainState::Expire, IoResult::Event(event)) => {
                self.deleted(*event)?;
                self.read_configs()
            }
            (DrainState::Configs { realms }, IoResult::Values(values)) => {
                self.configs_read(realms, values)
            }
            (DrainState::Upsert, result) => {
                self.upserted(result.child::<InboxWriteOutcome, InboxError>()?)
            }
            (DrainState::Wake { held }, IoResult::Event(event))
                if matches!(*event, Event::Net(NetEvent::InboxWoken)) =>
            {
                self.run_enqueue(held)
            }
            (DrainState::Enqueue, result) => self.enqueued(result.child::<(), EnqueueError>()?),
            (DrainState::DeleteLocal | DrainState::DeleteRemote, IoResult::Event(event)) => {
                self.deleted(*event)?;
                self.next_remote()
            }
            (
                DrainState::Remote {
                    holder,
                    records,
                    keys,
                },
                IoResult::Event(event),
            ) => match *event {
                Event::Net(NetEvent::Notification(answer)) => {
                    self.answered(holder, records, keys, answer)
                }
                other => Err(unexpected_event("NetEvent::Notification", &other)),
            },
            (DrainState::Head, IoResult::Event(event)) => match *event {
                Event::Storage(StorageEvent::IterResult { values, .. }) => {
                    Ok(Next::Done(head_rearm(values)))
                }
                Event::Storage(StorageEvent::Error { error }) => {
                    warn!(%error, "Failed to check for notification outbox records appended during drain");
                    Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
                }
                other => Err(unexpected_event("StorageEvent::IterResult", &other)),
            },
            (_, other) => Err(unexpected("an outbox drain result", &other)),
        }
    }
}

impl DrainOutboxOperation {
    pub fn new(local: Option<NodeId>, now_ms: u64) -> Self {
        Self {
            local,
            now_ms,
            state: DrainState::Page,
            start_after: None,
            configs: BTreeMap::new(),
            failed_holders: BTreeSet::new(),
            retry: false,
            page: Page::default(),
        }
    }

    fn read_page(&mut self) -> Turn {
        self.state = DrainState::Page;
        Ok(Next::Call(IoCall::Page {
            space: NOTIFICATION_OUTBOX_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.start_after.clone(),
            limit: OUTBOX_BATCH_SIZE + 1,
        }))
    }

    fn delete(&mut self, state: DrainState, keys: Vec<Key>) -> Turn {
        self.state = state;
        let space = || NOTIFICATION_OUTBOX_KEYSPACE;
        let deletes = keys.into_iter().map(|key| (space(), key)).collect();
        // Sent as an effect, so a failed delete comes back as an event and the run goes on.
        let delete = StorageEffect::BatchDelete {
            deletes,
            txn_id: None,
        };
        Ok(Next::Call(IoCall::from(Effect::Storage(delete))))
    }

    /// Logs a failed delete: the rows stay and the drain runs again later.
    fn deleted(&mut self, event: Event) -> Result<(), IoError> {
        match event {
            Event::Storage(StorageEvent::BatchDeleteResult { .. }) => Ok(()),
            Event::Storage(StorageEvent::Error { error }) => {
                warn!(%error, "Failed to delete notification outbox records");
                self.retry = true;
                Ok(())
            }
            other => Err(unexpected_event("a delete result", &other)),
        }
    }

    fn page_read(&mut self, rows: Vec<(Key, Value)>) -> Turn {
        let (records, has_more, next) = decode_page(rows, OUTBOX_BATCH_SIZE);
        self.start_after = next;
        if records.is_empty() {
            return match has_more && self.start_after.is_some() {
                true => self.read_page(),
                false => self.close(),
            };
        }
        let mut expired = Vec::new();
        let mut kept = Vec::with_capacity(records.len());
        for (key, record) in records {
            let age_ms = self.now_ms.saturating_sub(record.outbox_id.timestamp_ms());
            if age_ms > OUTBOX_RETENTION_MS {
                warn!(outbox_id = %record.outbox_id, age_ms, "Dropping expired notification outbox record");
                expired.push(key);
            } else {
                kept.push((key, record));
            }
        }
        self.page = Page {
            has_more,
            records: kept,
            ..Page::default()
        };
        // Each page reads the configs again, so a placement change reaches the rows it holds.
        self.configs.clear();
        if expired.is_empty() {
            return self.read_configs();
        }
        self.delete(DrainState::Expire, expired)
    }

    fn read_configs(&mut self) -> Turn {
        let realms: BTreeSet<RealmId> = (self.page.records.iter())
            .map(|(_, record)| record.record.recipient.realm_id)
            .filter(|realm_id| !self.configs.contains_key(realm_id))
            .collect();
        if realms.is_empty() {
            return self.group();
        }
        let realms: Vec<RealmId> = realms.into_iter().collect();
        let reads = (realms.iter())
            .map(|realm_id| {
                (
                    REALM_CONFIG_KEYSPACE,
                    Key::from(realm_id.as_bytes().to_vec()),
                )
            })
            .collect();
        self.state = DrainState::Configs { realms };
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn configs_read(&mut self, realms: Vec<RealmId>, values: Vec<Option<Value>>) -> Turn {
        for (realm_id, value) in realms.into_iter().zip(values) {
            let config = value.and_then(|bytes| match RealmConfigDocument::from_bytes(&bytes) {
                Ok(config) => Some(config),
                Err(error) => {
                    warn!(realm_id = %realm_id, %error, "Failed to decode realm config for notification drain");
                    None
                }
            });
            self.configs.insert(realm_id, config);
        }
        self.group()
    }

    /// Splits the page into the local batch and one batch per remote holder.
    fn group(&mut self) -> Turn {
        let Some(local) = self.local else {
            return self.close();
        };
        let mut remote: BTreeMap<NodeId, (Vec<NotificationRecord>, Vec<Key>)> = BTreeMap::new();
        let mut transient: BTreeMap<UserId, usize> = BTreeMap::new();
        for (key, outbox) in std::mem::take(&mut self.page.records) {
            let record = outbox.record;
            let realm_id = record.recipient.realm_id;
            let Some(config) = self.configs.get(&realm_id).and_then(Option::as_ref) else {
                warn!(realm_id = %realm_id, "Notification realm config unavailable; retrying delivery");
                self.retry = true;
                continue;
            };
            let holder = match resolve_inbox_holder(&record.recipient, config) {
                Ok(Some(holder)) => holder,
                Ok(None) => {
                    warn!(recipient = %record.recipient, "No eligible notification inbox holder; retrying delivery");
                    self.retry = true;
                    continue;
                }
                Err(error) => {
                    warn!(recipient = %record.recipient, %error, "Failed to resolve notification inbox holder");
                    self.retry = true;
                    continue;
                }
            };
            if holder != local && self.failed_holders.contains(&holder) {
                self.retry = true;
                continue;
            }
            // No batch holds more transient rows for one recipient than its inbox may keep.
            if record.class == NotificationClass::Transient {
                let count = transient.entry(record.recipient).or_default();
                if *count >= TRANSIENT_USER_CAP {
                    self.retry = true;
                    continue;
                }
                *count += 1;
            }
            if holder == local {
                self.page.local.push((key, record));
            } else {
                let group = remote.entry(holder).or_default();
                group.0.push(record);
                group.1.push(key);
            }
        }
        self.page.remote = (remote.into_iter())
            .map(|(holder, (records, keys))| (holder, records, keys))
            .collect();
        self.upsert_local()
    }

    fn upsert_local(&mut self) -> Turn {
        if self.page.local.is_empty() {
            return self.next_remote();
        }
        let records: Vec<_> = (self.page.local.iter())
            .map(|(_, record)| record.clone())
            .collect();
        self.state = DrainState::Upsert;
        let build = move || UpsertInboxOperation::new(records.clone());
        Ok(Next::Call(IoCall::retry_with(build, b"notification-inbox")))
    }

    fn upserted(&mut self, result: Result<InboxWriteOutcome, InboxError>) -> Turn {
        match result {
            Ok(outcome) if outcome.recipients.is_empty() => self.run_enqueue(outcome.held),
            Ok(outcome) => {
                self.state = DrainState::Wake { held: outcome.held };
                let wake = Effect::Net(NetEffect::WakeInbox(outcome.recipients));
                Ok(Next::Call(IoCall::from(wake)))
            }
            // Only the full inbox waits: its later half of transient rows stays, so the rest fits.
            Err(InboxError::TransientCap(recipient)) => {
                warn!(%recipient, "Notification inbox is full; retrying its delivery");
                self.retry = true;
                if !hold_back(&mut self.page.local, recipient) {
                    return self.next_remote();
                }
                self.upsert_local()
            }
            Err(error) => {
                warn!(%error, "Failed to deliver notifications to local inbox");
                self.retry = true;
                self.next_remote()
            }
        }
    }

    fn run_enqueue(&mut self, held: Vec<NotificationRecord>) -> Turn {
        let mut realms: BTreeMap<RealmId, Vec<NotificationRecord>> = BTreeMap::new();
        for record in held {
            let realm_id = record.recipient.realm_id;
            realms.entry(realm_id).or_default().push(record);
        }
        self.page.held = realms.into_iter().collect();
        self.next_enqueue()
    }

    /// Queues the next realm's held records; the outbox rows stay until every realm's are queued.
    fn next_enqueue(&mut self) -> Turn {
        let Some(local) = self.local else {
            return self.next_remote();
        };
        let Some((realm_id, held)) = self.page.held.pop_front() else {
            if self.page.unqueued {
                return self.next_remote();
            }
            let rows = std::mem::take(&mut self.page.local);
            let keys = rows.into_iter().map(|(key, _)| key).collect();
            return self.delete(DrainState::DeleteLocal, keys);
        };
        let config = self.configs.get(&realm_id).and_then(Option::as_ref);
        let enqueue = EnqueueDeliveriesOperation::new(local, config, &held, self.now_ms);
        self.state = DrainState::Enqueue;
        Ok(Next::Call(IoCall::child(enqueue)))
    }

    fn enqueued(&mut self, result: Result<(), EnqueueError>) -> Turn {
        if let Err(error) = result {
            warn!(%error, "Failed to queue notification deliveries");
            self.retry = true;
            self.page.unqueued = true;
        }
        self.next_enqueue()
    }

    fn next_remote(&mut self) -> Turn {
        let Some((holder, records, keys)) = self.page.remote.pop_front() else {
            return match self.page.has_more {
                true => self.read_page(),
                false => self.close(),
            };
        };
        self.state = DrainState::Remote {
            holder,
            records: records.clone(),
            keys,
        };
        let message = NotificationTransportMessage::DeliverBatch { records };
        let request = NotificationRequest {
            node: holder,
            message,
        };
        let effect = Effect::Net(NetEffect::Notification(Box::new(request)));
        Ok(Next::Call(IoCall::from(effect)))
    }

    fn answered(
        &mut self,
        holder: NodeId,
        records: Vec<NotificationRecord>,
        keys: Vec<Key>,
        answer: Result<Box<NotificationTransportMessage>, String>,
    ) -> Turn {
        let error = match answer.map(|answer| *answer) {
            Ok(NotificationTransportMessage::DeliverAck { .. }) => {
                return self.delete(DrainState::DeleteRemote, keys);
            }
            Ok(NotificationTransportMessage::InboxFull { recipient }) => {
                return self.remote_full(holder, records, keys, recipient);
            }
            Ok(NotificationTransportMessage::Reject(reason)) | Err(reason) => reason,
            Ok(_) => "unexpected notification response".to_string(),
        };
        warn!(holder = %holder, %error, "Failed to deliver notifications to remote holder");
        self.failed_holders.insert(holder);
        self.retry = true;
        self.next_remote()
    }

    /// The holder stored nothing: the full inbox keeps some transient rows back, the rest go again.
    fn remote_full(
        &mut self,
        holder: NodeId,
        records: Vec<NotificationRecord>,
        keys: Vec<Key>,
        recipient: UserId,
    ) -> Turn {
        warn!(holder = %holder, %recipient, "Remote notification inbox is full; retrying its delivery");
        self.retry = true;
        let mut rows: Vec<(Key, NotificationRecord)> = keys.into_iter().zip(records).collect();
        if !hold_back(&mut rows, recipient) {
            self.failed_holders.insert(holder);
        } else if !rows.is_empty() {
            let (keys, records) = rows.into_iter().unzip();
            self.page.remote.push_front((holder, records, keys));
        }
        self.next_remote()
    }

    /// A clean run checks for rows appended meanwhile; a failed one runs again later.
    fn close(&mut self) -> Turn {
        if self.retry {
            return Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)));
        }
        self.state = DrainState::Head;
        Ok(Next::Call(head_call()))
    }
}

/// Finds whether the outbox holds rows and, when asked to, arms the drain timer for them. It
/// only shortens a pending deadline, never pushes it later. The output is whether rows wait.
#[derive(Debug, PartialEq)]
pub struct RestoreOutboxOperation {
    shorten: Option<Duration>,
    /// Whether the scan found rows and the timer is being armed.
    arming: bool,
}

impl Operation for RestoreOutboxOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(Next::Call(IoCall::Page {
            space: NOTIFICATION_OUTBOX_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        match (self.arming, result) {
            (false, IoResult::Page { rows, .. }) => match (rows.is_empty(), self.shorten) {
                (false, Some(after)) => {
                    self.arming = true;
                    let key = TaskKey::DrainNotificationOutbox;
                    let arm = TaskEffect::ShortenTimer { key, after };
                    Ok(Next::Call(IoCall::from(Effect::Task(arm))))
                }
                (empty, _) => Ok(Next::Done(!empty)),
            },
            (true, IoResult::Event(event))
                if matches!(*event, Event::Task(TaskEvent::TimerScheduled { .. })) =>
            {
                Ok(Next::Done(true))
            }
            (_, other) => Err(unexpected("an outbox page or a timer", &other)),
        }
    }
}

impl RestoreOutboxOperation {
    /// Arms the drain timer within `after` when rows wait.
    pub fn shorten(after: Duration) -> Self {
        Self {
            shorten: Some(after),
            arming: false,
        }
    }

    /// Only reports whether rows wait; the caller decides how to arm the timer.
    pub fn probe() -> Self {
        Self {
            shorten: None,
            arming: false,
        }
    }
}

/// Keeps the earlier half of `recipient`'s transient rows; the later half stays in the outbox.
/// Returns whether `rows` held any.
fn hold_back(rows: &mut Vec<(Key, NotificationRecord)>, recipient: UserId) -> bool {
    let capped = |record: &NotificationRecord| {
        record.recipient == recipient && record.class == NotificationClass::Transient
    };
    let count = rows.iter().filter(|(_, record)| capped(record)).count();
    let mut kept = 0;
    rows.retain(|(_, record)| {
        kept += usize::from(capped(record));
        !capped(record) || kept <= count / 2
    });
    count > 0
}

/// The check for rows appended during the run, sent as an effect.
fn head_call() -> IoCall {
    IoCall::from(Effect::Storage(StorageEffect::Iter {
        key_space: NOTIFICATION_OUTBOX_KEYSPACE,
        prefix: None,
        start: None,
        limit: 2,
        txn_id: None,
    }))
}

/// When the drain runs again after a clean run: at once while records wait, later while only
/// malformed rows wait, never while the outbox is empty.
fn head_rearm(values: Vec<(Key, Value)>) -> Option<Duration> {
    let (records, has_more, _) = decode_page(values, 1);
    if !records.is_empty() {
        Some(Duration::ZERO)
    } else if has_more {
        Some(DELIVERY_RETRY_AFTER)
    } else {
        None
    }
}

/// Decodes one page read with one row more than `limit`; a malformed row stays for recovery.
fn decode_page(
    values: Vec<(Key, Value)>,
    limit: usize,
) -> (Vec<(Key, NotificationOutboxRecord)>, bool, Option<Key>) {
    let has_more = values.len() > limit;
    let page: Vec<_> = values.into_iter().take(limit).collect();
    let next = page.last().map(|(key, _)| key.clone());
    let records = (page.into_iter())
        .filter_map(|(key, value)| match NotificationOutboxRecord::from_bytes(&value) {
            Ok(record) => Some((key, record)),
            Err(error) => {
                warn!(%error, key = ?key.as_ref(), "Retaining malformed notification outbox record for recovery");
                None
            }
        })
        .collect();
    (records, has_more, next)
}

#[cfg(test)]
#[path = "outbox_tests.rs"]
mod call_tests;
