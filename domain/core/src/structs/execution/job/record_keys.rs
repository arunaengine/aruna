//! Builds the storage keys and prefixes of the append-only job record store.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::effects::{FetchCursor, FrameBoundsError};
use crate::id::NodeId;
use crate::keyspaces::FAMILY_PRUNE_KEYSPACE;
use crate::structs::execution::job::family::{
    JobFamilyId, JobRecordError, JobRecordKey, JobRecordKind, RECORD_KEY_BYTES, SubmissionId,
};
use crate::structs::execution::job::identity::{JobId, RETENTION_MS};
use crate::types::{Key, Value};
use ulid::Ulid;

/// Encoded width of a conflict row key: record key plus the rejected digest.
pub const CONFLICT_KEY_BYTES: usize = RECORD_KEY_BYTES + 32;

pub fn record_key(key: &JobRecordKey) -> Key {
    Key::from(key.to_bytes().as_slice())
}

pub fn family_prefix(family: &JobFamilyId) -> Key {
    Key::from(family.to_bytes().as_slice())
}

/// Prefix of every family of one submission, including idempotency conflicts.
pub fn submission_prefix(submission_id: SubmissionId) -> Key {
    Key::from(submission_id.0.as_slice())
}

/// Prefix of one kind inside one family, in the key order kinds are stored in.
pub fn kind_prefix(family: &JobFamilyId, kind: JobRecordKind) -> Key {
    let mut bytes = family.to_bytes().to_vec();
    bytes.push(kind.as_byte());
    Key::from(bytes.as_slice())
}

/// Key of a predecessor addressed by a 16-byte identity, zero-extended exactly
/// as that record kind derives its own subject.
pub fn id_key(
    family: &JobFamilyId,
    kind: JobRecordKind,
    id: [u8; 16],
    sequence: u64,
) -> JobRecordKey {
    let mut subject = [0u8; 32];
    subject[..16].copy_from_slice(&id);
    JobRecordKey {
        family: *family,
        kind,
        subject,
        sequence,
    }
}

/// Key of the budget one scheduler published; that kind is keyed by the node.
pub fn budget_key(family: &JobFamilyId, scheduler: NodeId) -> JobRecordKey {
    JobRecordKey {
        family: *family,
        kind: JobRecordKind::Budget,
        subject: *scheduler.as_bytes(),
        sequence: 0,
    }
}

/// Conflict rows keep the rejected digest in the key, so two different bytes
/// under one record key are both retained instead of overwriting each other.
pub fn conflict_key(key: &JobRecordKey, digest: &[u8; 32]) -> Key {
    let mut bytes = Vec::with_capacity(CONFLICT_KEY_BYTES);
    bytes.extend_from_slice(&key.to_bytes());
    bytes.extend_from_slice(digest);
    Key::from(bytes.as_slice())
}

/// Alias rows are append-only: the family is part of the key, so two families
/// claiming one `JobId` both stay visible instead of rebinding the first one.
pub fn alias_key(job_id: JobId, family: &JobFamilyId) -> Key {
    let mut bytes = job_id.to_bytes().to_vec();
    bytes.extend_from_slice(&family.to_bytes());
    Key::from(bytes.as_slice())
}

/// Families one alias may resolve to. Two families claiming one id is an
/// anomaly that stays visible instead of rebinding the first one.
pub const MAX_ALIAS_FAMILIES: usize = 8;

pub fn alias_prefix(job_id: JobId) -> Key {
    Key::from(job_id.to_bytes().as_slice())
}

/// The family an alias row names, read back from its key.
pub fn alias_family(key: &[u8]) -> Option<JobFamilyId> {
    let submission: [u8; 32] = key.get(16..48)?.try_into().ok()?;
    let request_digest: [u8; 32] = key.get(48..80)?.try_into().ok()?;
    Some(JobFamilyId {
        submission_id: SubmissionId(submission),
        request_digest,
    })
}

/// Prefix of the prune index rows ordered by due time.
pub const PRUNE_DUE_PREFIX: u8 = b'd';
const PRUNE_SLOT_PREFIX: u8 = b'f';

/// The prune index row of `family` that comes due at `due_ms`.
pub fn prune_due_key(due_ms: u64, family: &JobFamilyId) -> Key {
    let mut bytes = vec![PRUNE_DUE_PREFIX];
    bytes.extend_from_slice(&due_ms.to_be_bytes());
    bytes.extend_from_slice(&family.to_bytes());
    Key::from(bytes.as_slice())
}

/// The row naming the due time that is current for `family`; a due row it does not name is stale.
pub fn prune_slot_key(family: &JobFamilyId) -> Key {
    let mut bytes = vec![PRUNE_SLOT_PREFIX];
    bytes.extend_from_slice(&family.to_bytes());
    Key::from(bytes.as_slice())
}

/// Prefix of the prune index rows that name each family this node holds rows of, once per family.
pub fn prune_slot_prefix() -> Key {
    Key::from([PRUNE_SLOT_PREFIX].as_slice())
}

/// The family of a slot row.
pub fn parse_prune_slot(key: &[u8]) -> Option<JobFamilyId> {
    let rest = key.strip_prefix(&[PRUNE_SLOT_PREFIX])?;
    Some(JobFamilyId {
        submission_id: SubmissionId(rest.get(..32)?.try_into().ok()?),
        request_digest: rest.get(32..64)?.try_into().ok()?,
    })
}

/// Prefix of the `NODE_STATE_KEYSPACE` rows of the buckets a cutover took from this node whose
/// job family records are all queued for the new holders. Such a row has no value.
pub const HANDOVER_PREFIX: &[u8] = b"job_family_handover/";

/// The handover row of `bucket` in the cutover `transition_id`.
pub fn handover_key(transition_id: Ulid, bucket: u32) -> Key {
    let mut bytes = HANDOVER_PREFIX.to_vec();
    bytes.extend_from_slice(&transition_id.to_bytes());
    bytes.extend_from_slice(&bucket.to_be_bytes());
    Key::from(bytes.as_slice())
}

/// The cutover a handover row belongs to.
pub fn handover_transition(key: &[u8]) -> Option<Ulid> {
    let id = key.strip_prefix(HANDOVER_PREFIX)?.get(..16)?;
    Some(Ulid::from_bytes(id.try_into().ok()?))
}

/// The due time and family of a due row.
pub fn parse_prune_due(key: &[u8]) -> Option<(u64, JobFamilyId)> {
    let rest = key.strip_prefix(&[PRUNE_DUE_PREFIX])?;
    let due: [u8; 8] = rest.get(..8)?.try_into().ok()?;
    let submission: [u8; 32] = rest.get(8..40)?.try_into().ok()?;
    let request_digest: [u8; 32] = rest.get(40..72)?.try_into().ok()?;
    let family = JobFamilyId {
        submission_id: SubmissionId(submission),
        request_digest,
    };
    Some((u64::from_be_bytes(due), family))
}

/// The prune index rows a write at `now_ms` adds in its own transaction. Writers never read the
/// old row, so concurrent appends do not conflict; the prune pass drops rows the slot no longer names.
pub fn prune_rows(family: &JobFamilyId, now_ms: u64) -> [(&'static str, Key, Value); 2] {
    prune_rows_at(family, now_ms.saturating_add(RETENTION_MS))
}

/// The prune index rows that schedule `family` at `due_ms`.
pub fn prune_rows_at(family: &JobFamilyId, due_ms: u64) -> [(&'static str, Key, Value); 2] {
    [
        (
            FAMILY_PRUNE_KEYSPACE,
            prune_due_key(due_ms, family),
            Value::from(&[][..]),
        ),
        (
            FAMILY_PRUNE_KEYSPACE,
            prune_slot_key(family),
            Value::from(due_ms.to_be_bytes().as_slice()),
        ),
    ]
}

/// Audit and page cursors carry the last returned record key, which is bounded
/// and self-describing: a peer cannot hand back a marker of its own choosing.
pub fn cursor_of(key: &JobRecordKey) -> Result<FetchCursor, FrameBoundsError> {
    FetchCursor::new(key.to_bytes().to_vec())
}

pub fn cursor_key(cursor: &FetchCursor) -> Result<JobRecordKey, JobRecordError> {
    JobRecordKey::from_bytes(cursor.as_slice())
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn family() -> JobFamilyId {
        JobFamilyId {
            submission_id: SubmissionId([1u8; 32]),
            request_digest: [2u8; 32],
        }
    }

    #[test]
    fn keys_share_prefixes() {
        // Paging by submission, family, and kind must all be prefix scans of the
        // one record key, and a cursor must round-trip that key exactly.
        let key = JobRecordKey {
            family: family(),
            kind: JobRecordKind::Receipt,
            subject: [3u8; 32],
            sequence: 7,
        };
        let encoded = record_key(&key);
        assert!(encoded.starts_with(family_prefix(&family())));
        assert!(encoded.starts_with(submission_prefix(SubmissionId([1u8; 32]))));
        assert!(encoded.starts_with(kind_prefix(&family(), JobRecordKind::Receipt)));
        assert!(!encoded.starts_with(kind_prefix(&family(), JobRecordKind::Launch)));

        let cursor = cursor_of(&key).expect("bounded cursor");
        assert_eq!(cursor_key(&cursor), Ok(key));
        assert_eq!(
            JobRecordKey::from_bytes(&conflict_key(&key, &[4u8; 32])),
            Err(JobRecordError::MalformedKey)
        );
    }

    #[test]
    fn orders_by_kind() {
        // Kind prefixes must sort in declaration order, so a per-kind scan and
        // an audit page over the family agree on where one kind ends.
        let receipt = kind_prefix(&family(), JobRecordKind::Receipt);
        let update = kind_prefix(&family(), JobRecordKind::Update);
        assert!(receipt < update);
        assert!(record_key(&id_key(&family(), JobRecordKind::Receipt, [1u8; 16], 0)) < update);
    }

    #[test]
    fn derives_predecessor_keys() {
        // A predecessor key must be derivable from the successor alone: the
        // subject is zero-extended and the sequence addresses one update.
        let key = id_key(&family(), JobRecordKind::Update, [7u8; 16], 3);
        assert_eq!(key.subject[..16], [7u8; 16]);
        assert_eq!(key.subject[16..], [0u8; 16]);
        assert_eq!(key.sequence, 3);

        let scheduler = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
        let budget = budget_key(&family(), scheduler);
        assert_eq!(budget.subject, *scheduler.as_bytes());
        assert!(record_key(&budget).starts_with(kind_prefix(&family(), JobRecordKind::Budget)));
    }

    #[test]
    fn handover_keys_parse() {
        // The queue step reads the families from the slot rows and the cutover from its own rows.
        let slot = prune_slot_key(&family());
        assert!(slot.starts_with(prune_slot_prefix().as_ref()));
        assert_eq!(parse_prune_slot(&slot), Some(family()));
        assert_eq!(parse_prune_slot(&prune_due_key(1, &family())), None);

        let cutover = Ulid::from_bytes([6u8; 16]);
        let row = handover_key(cutover, 3);
        assert!(row.starts_with(HANDOVER_PREFIX));
        assert_eq!(handover_transition(&row), Some(cutover));
        assert_ne!(row, handover_key(cutover, 4));
        assert_eq!(handover_transition(b"job_family_outbox_cursor"), None);
    }

    #[test]
    fn alias_keeps_family() {
        // An alias row must name its family in the key, so a second family
        // claiming the same id is retained instead of rebinding the first.
        let job_id = JobId::from_bytes(Ulid::from_bytes([5u8; 16]).to_bytes());
        let key = alias_key(job_id, &family());
        assert!(key.starts_with(alias_prefix(job_id)));
        assert_eq!(alias_family(&key), Some(family()));
    }
}
