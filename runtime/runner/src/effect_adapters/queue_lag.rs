//! Probes the depth and age of durable queues and reports the lag to tracing and metrics.
//! Lag lines appear only while a queue is not empty, plus one final line when it drains.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::time::Duration;

use aruna_clock::unix_timestamp_millis;
use aruna_core::document::DocumentOutboxRecord;
use aruna_core::document_apply::waiting::WaitingEvent;
use aruna_core::effects::{IterStart, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    ADMIN_WAITING_KEYSPACE, DEAD_LETTER_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
    REFRESH_JOB_KEYSPACE, REPLICATION_JOB_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_p2p::NetHandle;
use byteview::ByteView;
use tracing::{info, warn};
use ulid::Ulid;

use aruna_storage::storage::handle::StorageHandle;

const SCAN_SIZE: usize = 1_024;
const SCAN_PAGE_LIMIT: usize = 8;
const QUEUE_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const ADMIN_PREFIX: &[u8] = b"document-sync-outbox-v1/admin-operation/";
// Key prefixes of `outbox_key` (aruna-ops-identity), each with the bytes before the record's ULID:
// admin keys put the origin node id (32 bytes) and the origin sequence (8 bytes) there.
const OUTBOX_LAYOUTS: [(&[u8], usize); 3] = [
    (ADMIN_PREFIX, 32 + 8),
    (b"document-sync-outbox-v1/delete/", 0),
    (b"document-sync-outbox-v1/upsert/", 0),
];

/// Depth and age of a durable work queue at one probe instant.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueLagSnapshot {
    /// Number of records observed (bounded by the page scan cap).
    pub depth: usize,
    /// True when the scan hit its page cap before draining the queue.
    pub depth_capped: bool,
    /// Age in milliseconds of the oldest relevant record, or 0 when empty.
    pub oldest_age_ms: u64,
    /// Records already due for processing (materialization queue only).
    pub due: usize,
}

/// One cadence's independently-fallible durable-queue probe results.
pub struct QueueLagSample {
    pub document_sync_outbox: Result<QueueLagSnapshot, String>,
    pub metadata_materialization: Result<QueueLagSnapshot, String>,
    /// Parked materialization jobs awaiting requeue; a depth that only grows
    /// means documents are failing to materialize.
    pub materialization_dead_letters: Result<QueueLagSnapshot, String>,
    pub blob_replication: Result<QueueLagSnapshot, String>,
    pub reference_metadata_refresh: Result<QueueLagSnapshot, String>,
    /// Pairs of a peer and a topic where the peer has not confirmed events of this node, which
    /// left the outbox when they were published.
    pub document_sync_delivery: Result<QueueLagSnapshot, String>,
    /// Changes of rights, groups and users that name an event this node has not taken in.
    pub admin_waiting_events: Result<QueueLagSnapshot, String>,
}

/// Tracks active queues so tracing includes one final sample after each drain.
#[derive(Default)]
pub struct QueueLagReporter {
    outbox_active: bool,
    materialization_active: bool,
    storage_active: bool,
}

impl QueueLagReporter {
    /// Probes every durable queue once, emits the tracing projection, and
    /// returns the same sample for the Prometheus projection.
    pub async fn sample(
        &mut self,
        storage: &StorageHandle,
        net: Option<&NetHandle>,
    ) -> QueueLagSample {
        let document_sync_outbox =
            probe_with_timeout(probe_outbox_lag(storage, self.outbox_active)).await;
        let metadata_materialization = probe_with_timeout(probe_materialization_lag(
            storage,
            self.materialization_active,
        ))
        .await;
        // Preserve the tracing gauge's position immediately after its two
        // durable scans rather than including the remaining metric probes.
        let storage_in_flight = storage.in_flight();
        let blob_replication =
            probe_with_timeout(probe_queue_depth(storage, REPLICATION_JOB_KEYSPACE, false)).await;
        let reference_metadata_refresh =
            probe_with_timeout(probe_queue_depth(storage, REFRESH_JOB_KEYSPACE, false)).await;
        let materialization_dead_letters =
            probe_with_timeout(probe_queue_depth(storage, DEAD_LETTER_KEYSPACE, false)).await;
        let document_sync_delivery = probe_with_timeout(probe_delivery(net)).await;
        let admin_waiting_events = probe_with_timeout(probe_waiting_events(storage)).await;
        let sample = QueueLagSample {
            document_sync_outbox,
            metadata_materialization,
            materialization_dead_letters,
            blob_replication,
            reference_metadata_refresh,
            document_sync_delivery,
            admin_waiting_events,
        };
        self.outbox_active = report_outbox_lag(&sample.document_sync_outbox, self.outbox_active);
        self.materialization_active = report_materialization_lag(
            &sample.metadata_materialization,
            self.materialization_active,
        );
        self.storage_active = report_storage_lag(storage_in_flight, self.storage_active);
        sample
    }
}

fn report_outbox_lag(probe: &Result<QueueLagSnapshot, String>, was_active: bool) -> bool {
    let snapshot = match probe {
        Ok(snapshot) => snapshot,
        Err(error) => {
            warn!(error = %error, "Failed to probe document sync outbox lag");
            return was_active;
        }
    };
    emit_queue_depth("document_sync_outbox", snapshot, was_active)
}

fn report_materialization_lag(probe: &Result<QueueLagSnapshot, String>, was_active: bool) -> bool {
    let snapshot = match probe {
        Ok(snapshot) => snapshot,
        Err(error) => {
            warn!(error = %error, "Failed to probe metadata materialization queue lag");
            return was_active;
        }
    };
    let active = snapshot.depth > 0;
    if active || was_active {
        info!(
            event = "queue.lag",
            queue = "metadata_materialization",
            depth = snapshot.depth,
            due = snapshot.due,
            pending = snapshot.depth.saturating_sub(snapshot.due),
            depth_capped = snapshot.depth_capped,
            oldest_due_age_ms = snapshot.oldest_age_ms,
            "Metadata materialization queue lag"
        );
    }
    active
}

fn report_storage_lag(in_flight: u64, was_active: bool) -> bool {
    let active = in_flight > 0;
    if active || was_active {
        info!(
            event = "queue.lag",
            queue = "storage_effects",
            depth = in_flight,
            "Storage effect queue lag"
        );
    }
    active
}

/// The events of this node that peers have not confirmed; none without a net transport.
async fn probe_delivery(net: Option<&NetHandle>) -> Result<QueueLagSnapshot, String> {
    let Some(net) = net else {
        return Ok(QueueLagSnapshot::default());
    };
    let now_ms = unix_timestamp_millis();
    let sampled = net.delivery_lag(now_ms).await;
    let lag = sampled.map_err(|error| error.to_string())?;
    Ok(QueueLagSnapshot {
        depth: lag.owed,
        oldest_age_ms: lag.oldest_ms.map_or(0, |made| now_ms.saturating_sub(made)),
        ..QueueLagSnapshot::default()
    })
}

async fn probe_with_timeout<F>(probe: F) -> Result<QueueLagSnapshot, String>
where
    F: Future<Output = Result<QueueLagSnapshot, String>>,
{
    match tokio::time::timeout(QUEUE_PROBE_TIMEOUT, probe).await {
        Ok(result) => result,
        Err(_) => Err("queue probe timed out".to_string()),
    }
}

fn emit_queue_depth(queue: &'static str, snapshot: &QueueLagSnapshot, was_active: bool) -> bool {
    let active = snapshot.depth > 0;
    if active || was_active {
        info!(
            event = "queue.lag",
            queue,
            depth = snapshot.depth,
            depth_capped = snapshot.depth_capped,
            oldest_age_ms = snapshot.oldest_age_ms,
            "Queue lag"
        );
    }
    active
}

/// Probe the document sync outbox depth and oldest-enqueue age. When
/// `assume_active` is false the first page reads a single key so an empty
/// queue costs one read; depth stays correct via subsequent pages.
pub async fn probe_outbox_lag(
    storage: &StorageHandle,
    assume_active: bool,
) -> Result<QueueLagSnapshot, String> {
    let mut depth = 0usize;
    let mut capped = false;
    let mut oldest_record_ms: Option<u64> = None;
    let mut skipped_rows = 0usize;
    let mut undated_rows = 0usize;
    let mut start_after: Option<ByteView> = None;
    for page in 0..SCAN_PAGE_LIMIT {
        let limit = first_page_limit(page, assume_active);
        let (rows, next) =
            iter_page(storage, SYNC_OUTBOX_KEYSPACE, start_after.take(), limit).await?;
        depth += rows.len();
        for (key, value) in &rows {
            let record_ms = match row_age(key, value, oldest_record_ms) {
                RowAge::Enqueued(record_ms) => record_ms,
                RowAge::Unknown => {
                    skipped_rows += 1;
                    continue;
                }
                RowAge::Undated => {
                    undated_rows += 1;
                    continue;
                }
            };
            oldest_record_ms =
                Some(oldest_record_ms.map_or(record_ms, |oldest| oldest.min(record_ms)));
        }
        if !advance(&mut start_after, next, page, &mut capped) {
            break;
        }
    }
    // A stuck admin row without a time would hide behind the age of fresh rows.
    if undated_rows > 0 {
        return Err(format!(
            "no enqueue time in {undated_rows} admin outbox rows"
        ));
    }
    // An age read from no row at all would look healthy, so the probe reports a failure.
    if skipped_rows > 0 && oldest_record_ms.is_none() {
        return Err(format!("no enqueue time in {skipped_rows} outbox rows"));
    }
    if skipped_rows > 0 {
        warn!(
            skipped_rows,
            "Skipped document sync outbox rows without an enqueue time"
        );
    }
    Ok(QueueLagSnapshot {
        depth,
        depth_capped: capped,
        oldest_age_ms: oldest_record_ms
            .map(|record_ms| unix_timestamp_millis().saturating_sub(record_ms))
            .unwrap_or(0),
        due: 0,
    })
}

/// Probe the metadata materialization queue depth, the number of jobs already
/// due, and the age of the oldest due job.
pub async fn probe_materialization_lag(
    storage: &StorageHandle,
    assume_active: bool,
) -> Result<QueueLagSnapshot, String> {
    let now_ms = unix_timestamp_millis();
    let mut depth = 0usize;
    let mut due = 0usize;
    let mut capped = false;
    let mut oldest_due_ms: Option<u64> = None;
    let mut start_after: Option<ByteView> = None;
    for page in 0..SCAN_PAGE_LIMIT {
        let limit = first_page_limit(page, assume_active);
        let (rows, next) = iter_page(
            storage,
            MATERIALIZATION_JOB_KEYSPACE,
            start_after.take(),
            limit,
        )
        .await?;
        depth += rows.len();
        for (key, _) in &rows {
            // Job keys are prefixed with the big-endian due timestamp.
            let Some(due_at_ms) = due_prefix_ms(key) else {
                continue;
            };
            if due_at_ms <= now_ms {
                due += 1;
                oldest_due_ms = Some(oldest_due_ms.map_or(due_at_ms, |old| old.min(due_at_ms)));
            }
        }
        if !advance(&mut start_after, next, page, &mut capped) {
            break;
        }
    }
    Ok(QueueLagSnapshot {
        depth,
        depth_capped: capped,
        oldest_age_ms: oldest_due_ms
            .map(|due_ms| now_ms.saturating_sub(due_ms))
            .unwrap_or(0),
        due,
    })
}

/// Probe the admin events that wait for others, with the age of the one that waits longest.
async fn probe_waiting_events(storage: &StorageHandle) -> Result<QueueLagSnapshot, String> {
    let mut snapshot = QueueLagSnapshot::default();
    let mut oldest_ms: Option<u64> = None;
    let mut start_after: Option<ByteView> = None;
    for page in 0..SCAN_PAGE_LIMIT {
        let limit = first_page_limit(page, false);
        let (rows, next) =
            iter_page(storage, ADMIN_WAITING_KEYSPACE, start_after.take(), limit).await?;
        snapshot.depth += rows.len();
        for (_, value) in &rows {
            let row = WaitingEvent::from_bytes(value).map_err(|error| error.to_string())?;
            oldest_ms = Some(oldest_ms.map_or(row.since_ms, |oldest| oldest.min(row.since_ms)));
        }
        if !advance(&mut start_after, next, page, &mut snapshot.depth_capped) {
            break;
        }
    }
    let now_ms = unix_timestamp_millis();
    snapshot.oldest_age_ms = oldest_ms.map_or(0, |since| now_ms.saturating_sub(since));
    Ok(snapshot)
}

/// Probe the depth of a keyspace-backed queue without record-age semantics.
pub async fn probe_queue_depth(
    storage: &StorageHandle,
    key_space: &'static str,
    assume_active: bool,
) -> Result<QueueLagSnapshot, String> {
    let mut depth = 0usize;
    let mut capped = false;
    let mut start_after: Option<ByteView> = None;
    for page in 0..SCAN_PAGE_LIMIT {
        let limit = first_page_limit(page, assume_active);
        let (keys, next) = iter_page(storage, key_space, start_after.take(), limit).await?;
        depth += keys.len();
        if !advance(&mut start_after, next, page, &mut capped) {
            break;
        }
    }
    Ok(QueueLagSnapshot {
        depth,
        depth_capped: capped,
        oldest_age_ms: 0,
        due: 0,
    })
}

fn first_page_limit(page: usize, assume_active: bool) -> usize {
    // The first probe uses limit 1 so an empty queue costs one key read.
    if page == 0 && !assume_active {
        1
    } else {
        SCAN_SIZE
    }
}

/// Advances the paging cursor. Returns false when the scan should stop, setting
/// `capped` when it stopped because the page cap was reached mid-queue.
fn advance(
    start_after: &mut Option<ByteView>,
    next: Option<ByteView>,
    page: usize,
    capped: &mut bool,
) -> bool {
    match next {
        Some(next) if page + 1 < SCAN_PAGE_LIMIT => {
            *start_after = Some(next);
            true
        }
        Some(_) => {
            *capped = true;
            false
        }
        None => false,
    }
}

async fn iter_page(
    storage: &StorageHandle,
    key_space: &'static str,
    start_after: Option<ByteView>,
    limit: usize,
) -> Result<(Vec<(ByteView, ByteView)>, Option<ByteView>), String> {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: None,
            start: start_after.map(IterStart::After),
            limit,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult {
            values,
            next_start_after,
        }) => Ok((values, next_start_after)),
        Event::Storage(StorageEvent::Error { error }) => Err(error.to_string()),
        other => Err(format!("unexpected storage event: {other:?}")),
    }
}

/// What an outbox row tells about its enqueue time.
enum RowAge {
    Enqueued(u64),
    /// The key has no known layout.
    Unknown,
    /// A known admin row that holds no reliable time.
    Undated,
}

/// The enqueue time of an outbox row: its incarnation when recovery queued it again, else the
/// minted ULID of its key.
fn row_age(key: &[u8], value: &[u8], oldest_ms: Option<u64>) -> RowAge {
    let Some(key_ms) = outbox_enqueued_ms(key) else {
        return RowAge::Unknown;
    };
    let admin = key.starts_with(ADMIN_PREFIX);
    // Upsert rows can hold whole documents, so only a row that may be the oldest is decoded.
    if !admin && oldest_ms.is_some_and(|oldest| oldest <= key_ms) {
        return RowAge::Enqueued(key_ms);
    }
    let Ok(record) = postcard::from_bytes::<DocumentOutboxRecord>(value) else {
        return match admin {
            true => RowAge::Undated,
            false => RowAge::Enqueued(key_ms),
        };
    };
    RowAge::Enqueued(record.incarnation.map_or(key_ms, |id| id.timestamp_ms()))
}

/// The enqueue time of an outbox key: the timestamp of the record's ULID, which follows the
/// key's prefix and, in admin keys, the origin. A key of no known layout gives `None`.
fn outbox_enqueued_ms(key: &[u8]) -> Option<u64> {
    let &(prefix, origin) = OUTBOX_LAYOUTS
        .iter()
        .find(|(prefix, _)| key.starts_with(prefix))?;
    let start = prefix.len() + origin;
    let bytes: [u8; 16] = key.get(start..start + 16)?.try_into().ok()?;
    Some(Ulid::from_bytes(bytes).timestamp_ms())
}

fn due_prefix_ms(key: &[u8]) -> Option<u64> {
    let bytes: [u8; 8] = key.get(..8)?.try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_storage::storage::memory::MemoryStorage;

    #[test]
    fn reads_outbox_layouts() {
        let ulid = Ulid::from_parts(1_750_000_000_000, 42);
        let target = Ulid::from_parts(1, 7).to_bytes();
        let mut upsert = b"document-sync-outbox-v1/upsert/".to_vec();
        upsert.extend_from_slice(&ulid.to_bytes());
        upsert.extend_from_slice(&target);
        let mut delete = b"document-sync-outbox-v1/delete/".to_vec();
        delete.extend_from_slice(&ulid.to_bytes());
        delete.extend_from_slice(&target);
        let mut admin = b"document-sync-outbox-v1/admin-operation/".to_vec();
        admin.extend_from_slice(&[3u8; 32]);
        admin.extend_from_slice(&9u64.to_be_bytes());
        admin.extend_from_slice(&ulid.to_bytes());
        admin.extend_from_slice(&target);
        let mut unknown = b"upsert/".to_vec();
        unknown.extend_from_slice(&ulid.to_bytes());

        assert_eq!(outbox_enqueued_ms(&upsert), Some(1_750_000_000_000));
        assert_eq!(outbox_enqueued_ms(&delete), Some(1_750_000_000_000));
        assert_eq!(outbox_enqueued_ms(&admin), Some(1_750_000_000_000));
        assert_eq!(outbox_enqueued_ms(&unknown), None);
        assert_eq!(
            outbox_enqueued_ms(b"document-sync-outbox-v1/delete/short"),
            None
        );
    }

    #[test]
    fn due_at_timestamp() {
        let mut key = 1_234_567u64.to_be_bytes().to_vec();
        key.extend_from_slice(&[0u8; 32]);
        assert_eq!(due_prefix_ms(&key), Some(1_234_567));
        assert_eq!(due_prefix_ms(&[1, 2, 3]), None);
    }

    async fn write_key(storage: &StorageHandle, key_space: &'static str, key: Vec<u8>) {
        let event = storage
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: ByteView::from(key),
                value: ByteView::from(&b"1"[..]),
                txn_id: None,
            })
            .await;
        assert!(
            matches!(event, Event::Storage(StorageEvent::WriteResult { .. })),
            "unexpected write event: {event:?}"
        );
    }

    #[tokio::test]
    async fn probe_outbox_age() {
        let storage = MemoryStorage::open();

        let empty = probe_outbox_lag(&storage, false).await.unwrap();
        assert_eq!(empty, QueueLagSnapshot::default());

        let old = Ulid::from_parts(unix_timestamp_millis().saturating_sub(5_000), 1);
        let recent = Ulid::from_parts(unix_timestamp_millis(), 2);
        for ulid in [old, recent] {
            let mut key = b"document-sync-outbox-v1/upsert/".to_vec();
            key.extend_from_slice(&ulid.to_bytes());
            write_key(&storage, SYNC_OUTBOX_KEYSPACE, key).await;
        }

        let snapshot = probe_outbox_lag(&storage, false).await.unwrap();
        assert_eq!(snapshot.depth, 2);
        assert!(!snapshot.depth_capped);
        assert!(snapshot.oldest_age_ms >= 5_000, "{snapshot:?}");
    }

    #[tokio::test]
    async fn unknown_keys_fail() {
        let storage = MemoryStorage::open();
        let ulid = Ulid::from_parts(1_750_000_000_000, 1);
        let mut unknown = b"upsert/".to_vec();
        unknown.extend_from_slice(&ulid.to_bytes());
        write_key(&storage, SYNC_OUTBOX_KEYSPACE, unknown).await;
        assert!(probe_outbox_lag(&storage, false).await.is_err());

        let mut known = b"document-sync-outbox-v1/delete/".to_vec();
        known.extend_from_slice(&ulid.to_bytes());
        write_key(&storage, SYNC_OUTBOX_KEYSPACE, known).await;
        let snapshot = probe_outbox_lag(&storage, false).await.unwrap();
        assert_eq!(snapshot.depth, 2);
    }

    // The age of the waiting events is that of the one that came first, whatever its key.
    #[tokio::test]
    async fn probe_waiting_age() {
        use aruna_core::document::{
            DocumentChange, DocumentChangeKind, DocumentEvent, DocumentSyncRevision, DocumentTarget,
        };
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_core::structs::placement::record::PlacementRef;
        use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;

        let storage = MemoryStorage::open();
        let empty = probe_waiting_events(&storage).await.unwrap();
        assert_eq!(empty, QueueLagSnapshot::default());

        let realm_id = RealmId::from_bytes([1; 32]);
        let event_id = Ulid::from_parts(1, 1);
        let change = DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: 1,
                event_id,
                actor: iroh::SecretKey::from_bytes(&[2; 32]).public(),
                updated_at_ms: 1,
            },
            kind: DocumentChangeKind::Delete,
            placement: PlacementRef::NIL,
        };
        let now_ms = unix_timestamp_millis();
        for (key, since_ms) in [(1u8, now_ms), (2, now_ms - 5_000)] {
            let waiting = WaitingEvent {
                identity: SyncQuarantineIdentity {
                    topic: irokle::TopicId::from_bytes([3; 32]),
                    actor: irokle::ActorId::from_bytes([4; 32]),
                    actor_seq: 1,
                    position: 0,
                },
                event: DocumentEvent::Delete {
                    event_id,
                    target: DocumentTarget::RealmConfig { realm_id },
                    change,
                },
                since_ms,
            };
            let write = StorageEffect::Write {
                key_space: ADMIN_WAITING_KEYSPACE,
                key: ByteView::from(vec![key]),
                value: ByteView::from(waiting.to_bytes().unwrap()),
                txn_id: None,
            };
            storage.send_storage_effect(write).await;
        }
        let snapshot = probe_waiting_events(&storage).await.unwrap();
        assert_eq!(snapshot.depth, 2);
        assert!(snapshot.oldest_age_ms >= 5_000, "{snapshot:?}");
    }

    #[tokio::test]
    async fn probe_queue_records() {
        let storage = MemoryStorage::open();
        for index in 0u32..3 {
            write_key(
                &storage,
                aruna_core::keyspaces::REPLICATION_JOB_KEYSPACE,
                index.to_be_bytes().to_vec(),
            )
            .await;
        }
        let snapshot = probe_queue_depth(
            &storage,
            aruna_core::keyspaces::REPLICATION_JOB_KEYSPACE,
            false,
        )
        .await
        .unwrap();
        assert_eq!(snapshot.depth, 3);
        assert_eq!(snapshot.oldest_age_ms, 0);
    }
}
