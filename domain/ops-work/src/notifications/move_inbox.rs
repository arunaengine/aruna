//! Moves stored inbox notices whose recipient moved to another holder, and deletes local copies
//! only once the new holder has stored them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::slice::from_ref;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{NOTIFICATION_INBOX_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::storage_entries::inbox_delete_entries;
use aruna_core::structs::execution::notification::{
    NotificationRecord, NotificationRequest, NotificationTransportMessage, notification_inbox_key,
    parse_inbox_key,
};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{Key, KeySpace, Value};
use tracing::warn;

use crate::notifications::checks::validate_moved_batch;
use crate::notifications::placement::resolve_inbox_holder;
use crate::notifications::{unexpected, unexpected_event};

pub(crate) const MOVE_PAGE_SIZE: usize = 256;
pub(crate) const MOVE_POLL_AFTER: Duration = Duration::from_secs(60 * 60);
pub(crate) const MOVE_RETRY_AFTER: Duration = Duration::from_secs(30);

type Turn = Result<Next<Duration>, IoError>;

/// Sweeps local inbox rows page by page and sends notices belonging to another holder with
/// `MoveInbox`. Local rows stay until the new holder answers `DeliverAck`.
#[derive(Clone, Debug, PartialEq)]
pub struct MoveInboxOperation {
    local: Option<NodeId>,
    now_ms: u64,
    state: MoveState,
    start_after: Option<Key>,
    configs: BTreeMap<RealmId, Option<RealmConfigDocument>>,
    failed: BTreeSet<NodeId>,
    retry: bool,
    page: MovePage,
}

#[derive(Clone, Debug, Default, PartialEq)]
enum MoveState {
    #[default]
    Page,
    Configs {
        realms: Vec<RealmId>,
    },
    Send {
        holder: NodeId,
        sent: Vec<MovedRow>,
    },
    Delete,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct MovePage {
    next: Option<Key>,
    rows: Vec<MovedRow>,
    remote: VecDeque<(NodeId, Vec<MovedRow>)>,
}

#[derive(Clone, Debug, PartialEq)]
struct MovedRow {
    record: NotificationRecord,
    raw: Value,
}

impl Operation for MoveInboxOperation {
    type Output = Duration;
    type Error = IoError;

    fn first(&mut self) -> Turn {
        if self.local.is_none() {
            return Ok(Next::Done(MOVE_POLL_AFTER));
        }
        self.read_page()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match (std::mem::take(&mut self.state), result) {
            (MoveState::Page, IoResult::Page { rows, next }) => self.page_read(rows, next),
            (MoveState::Configs { realms }, IoResult::Values(values)) => {
                self.configs_read(realms, values)
            }
            (MoveState::Send { holder, sent }, IoResult::Event(event)) => match *event {
                Event::Net(NetEvent::Notification(answer)) => self.answered(holder, sent, answer),
                other => Err(unexpected_event("NetEvent::Notification", &other)),
            },
            (MoveState::Delete, result) => {
                match result.child::<bool, IoError>()? {
                    Ok(true) => self.retry = true,
                    Ok(false) => {}
                    Err(error) => {
                        warn!(%error, "Failed to delete moved inbox rows");
                        self.retry = true;
                    }
                }
                self.next_remote()
            }
            (_, other) => Err(unexpected("a move inbox result", &other)),
        }
    }
}

impl MoveInboxOperation {
    pub fn new(local: Option<NodeId>, now_ms: u64) -> Self {
        Self {
            local,
            now_ms,
            state: MoveState::Page,
            start_after: None,
            configs: BTreeMap::new(),
            failed: BTreeSet::new(),
            retry: false,
            page: MovePage::default(),
        }
    }

    fn read_page(&mut self) -> Turn {
        self.state = MoveState::Page;
        Ok(Next::Call(IoCall::Page {
            space: NOTIFICATION_INBOX_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.start_after.clone(),
            limit: MOVE_PAGE_SIZE,
        }))
    }

    fn page_read(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        self.page = MovePage {
            next,
            ..MovePage::default()
        };
        for (key, value) in rows {
            let parsed = match (
                parse_inbox_key(&key),
                NotificationRecord::from_bytes(&value),
            ) {
                (Ok(parsed), Ok(record)) => (parsed, record),
                (Err(error), _) | (_, Err(error)) => {
                    warn!(%error, "Skipping malformed inbox row during inbox move");
                    continue;
                }
            };
            let ((recipient, created, id), record) = parsed;
            if (recipient, created, id)
                != (
                    record.recipient,
                    record.created_at_ms,
                    record.notification_id,
                )
            {
                warn!("Skipping mismatched inbox row during inbox move");
                continue;
            }
            if record.expires_at_ms() <= self.now_ms {
                continue;
            }
            // The new holder refuses a whole batch for one such notice, so it stays here.
            if let Err(error) = validate_moved_batch(from_ref(&record), self.now_ms) {
                warn!(%error, "Keeping an inbox notice that no other node takes");
                continue;
            }
            self.page.rows.push(MovedRow { record, raw: value });
        }
        if self.page.rows.is_empty() {
            return self.next_remote();
        }
        // Each page rereads configs so a mid-sweep membership change takes effect at once.
        self.configs.clear();
        self.read_configs()
    }

    fn read_configs(&mut self) -> Turn {
        let realms: BTreeSet<RealmId> = (self.page.rows.iter())
            .map(|row| row.record.recipient.realm_id)
            .collect();
        let realms: Vec<RealmId> = realms.into_iter().collect();
        let reads = (realms.iter())
            .map(|realm_id| {
                (
                    REALM_CONFIG_KEYSPACE,
                    Key::from(realm_id.as_bytes().to_vec()),
                )
            })
            .collect();
        self.state = MoveState::Configs { realms };
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn configs_read(&mut self, realms: Vec<RealmId>, values: Vec<Option<Value>>) -> Turn {
        for (realm_id, value) in realms.into_iter().zip(values) {
            let config = value.and_then(|bytes| match RealmConfigDocument::from_bytes(&bytes) {
                Ok(config) => Some(config),
                Err(error) => {
                    warn!(%realm_id, %error, "Failed to decode realm config for inbox move");
                    None
                }
            });
            self.configs.insert(realm_id, config);
        }
        self.group()
    }

    fn group(&mut self) -> Turn {
        let Some(local) = self.local else {
            return self.finish();
        };
        let mut remote: BTreeMap<(NodeId, RealmId), Vec<MovedRow>> = BTreeMap::new();
        // The rows of a person follow each other, so one look at the nodes serves them all.
        let mut known = None;
        for row in std::mem::take(&mut self.page.rows) {
            let recipient = row.record.recipient;
            let realm_id = recipient.realm_id;
            let Some(config) = self.configs.get(&realm_id).and_then(Option::as_ref) else {
                self.retry = true;
                continue;
            };
            let found = match known {
                Some((person, holder)) if person == recipient => Ok(Some(holder)),
                _ => resolve_inbox_holder(&recipient, config),
            };
            let holder = match found {
                Ok(Some(holder)) => holder,
                Ok(None) => {
                    self.retry = true;
                    continue;
                }
                Err(error) => {
                    warn!(%recipient, %error, "Failed to resolve inbox holder");
                    self.retry = true;
                    continue;
                }
            };
            known = Some((recipient, holder));
            if holder == local {
                continue;
            }
            if self.failed.contains(&holder) {
                self.retry = true;
                continue;
            }
            remote.entry((holder, realm_id)).or_default().push(row);
        }
        self.page.remote = remote
            .into_iter()
            .map(|((holder, _), rows)| (holder, rows))
            .collect();
        self.next_remote()
    }

    fn next_remote(&mut self) -> Turn {
        let Some((holder, sent)) = self.page.remote.pop_front() else {
            if let Some(next) = self.page.next.take() {
                self.start_after = Some(next);
                return self.read_page();
            }
            return self.finish();
        };
        let records = sent.iter().map(|row| row.record.clone()).collect();
        self.state = MoveState::Send { holder, sent };
        let message = NotificationTransportMessage::MoveInbox { records };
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
        sent: Vec<MovedRow>,
        answer: Result<Box<NotificationTransportMessage>, String>,
    ) -> Turn {
        let error = match answer.map(|answer| *answer) {
            Ok(NotificationTransportMessage::DeliverAck { .. }) => {
                self.state = MoveState::Delete;
                let build = move || DeleteMovedOperation::new(holder, sent.clone());
                return Ok(Next::Call(IoCall::retry_with(build, b"move-inbox")));
            }
            Ok(NotificationTransportMessage::Reject(reason))
            | Ok(NotificationTransportMessage::Unavailable(reason))
            | Err(reason) => reason,
            Ok(other) => format!("unexpected move inbox response: {}", other.label()),
        };
        warn!(%holder, %error, "Failed to move inbox notices to current holder");
        self.failed.insert(holder);
        self.retry = true;
        self.next_remote()
    }

    fn finish(&self) -> Turn {
        let after = if self.retry {
            MOVE_RETRY_AFTER
        } else {
            MOVE_POLL_AFTER
        };
        Ok(Next::Done(after))
    }
}

/// Deletes moved inbox rows only while each row still holds the exact bytes sent to the new
/// holder, so a concurrent mark-read stays and moves on the next pass. They also stay when `holder`
/// lost the inbox before its answer came, as it may have sent them back.
#[derive(Clone, Debug, PartialEq)]
struct DeleteMovedOperation {
    holder: NodeId,
    rows: Vec<MovedRow>,
    deleting: bool,
    changed: bool,
}

impl Operation for DeleteMovedOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let Some(first) = self.rows.first() else {
            return Ok(Next::Done(false));
        };
        // All rows of one message belong to one realm.
        let realm_id = first.record.recipient.realm_id;
        let config = Key::from(realm_id.as_bytes().to_vec());
        let rows = (self.rows.iter()).map(|row| {
            let key = notification_inbox_key(
                row.record.recipient,
                row.record.created_at_ms,
                row.record.notification_id,
            );
            (NOTIFICATION_INBOX_KEYSPACE, key)
        });
        let reads = [(REALM_CONFIG_KEYSPACE, config)].into_iter().chain(rows);
        Ok(Next::Call(IoCall::Read(reads.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.deleting {
            result.done()?;
            return Ok(Next::Done(self.changed));
        }
        let mut current = result.values()?.into_iter();
        let config = current.next().flatten();
        let config = config.and_then(|value| RealmConfigDocument::from_bytes(&value).ok());
        // The rows of a person follow each other here as well.
        let mut known = None;
        let mut holds = |person| match known {
            Some((last, holds)) if last == person => holds,
            _ => {
                let holder = config
                    .as_ref()
                    .map(|config| resolve_inbox_holder(&person, config));
                let holds = matches!(holder, Some(Ok(Some(holder))) if holder == self.holder);
                known = Some((person, holds));
                holds
            }
        };
        let mut deletes: Vec<(KeySpace, Key)> = Vec::new();
        for (row, stored) in self.rows.iter().zip(current) {
            match stored {
                Some(bytes) if bytes == row.raw && holds(row.record.recipient) => {
                    deletes.extend(inbox_delete_entries(&row.record));
                }
                Some(_) => self.changed = true,
                None => {}
            }
        }
        if deletes.is_empty() {
            return Ok(Next::Done(self.changed));
        }
        self.deleting = true;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl DeleteMovedOperation {
    fn new(holder: NodeId, rows: Vec<MovedRow>) -> Self {
        Self {
            holder,
            rows,
            deleting: false,
            changed: false,
        }
    }
}

#[cfg(test)]
#[path = "move_inbox_tests.rs"]
mod tests;
