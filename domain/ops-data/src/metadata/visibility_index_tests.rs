//! Tests the anonymous visibility index: rechecks, fail-closed reads, rebuilds and cursors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::api::MetadataApiError;
use crate::metadata::api::public_page::{EARLIEST_PAGES, EarliestPublicOperation};
use crate::metadata::repository::create_outbox_entries;
use aruna_core::calls::ChildOutcome;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::time::unix_timestamp_millis;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use std::collections::{HashMap, HashSet};

const REALM: RealmId = RealmId([1; 32]);

async fn read_state(context: &DriverContext) -> Result<Option<VisibilityState>, StorageReadError> {
    let read = StorageEffect::Read {
        key_space: VISIBILITY_STATE_KEYSPACE,
        key: state_key(),
        txn_id: None,
    };
    match context
        .storage_handle
        .send_effect(Effect::Storage(read))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(
            value.and_then(|value| postcard::from_bytes::<VisibilityState>(value.as_ref()).ok())
        ),
        other => Err(StorageReadError::Storage(StorageError::ReadError(
            other.label().to_string(),
        ))),
    }
}

async fn visible_page(
    context: &DriverContext,
    from_ms: u64,
    until_ms: u64,
    after: Option<Key>,
    limit: usize,
) -> Result<VisiblePage, VisibilityError> {
    drive(
        VisiblePageOperation::new((from_ms, until_ms), after, limit),
        context,
    )
    .await
}

async fn earliest_visible(context: &DriverContext) -> Result<Option<u64>, MetadataApiError> {
    drive(EarliestPublicOperation::new(REALM, None), context).await
}

async fn effective_datestamp(
    context: &DriverContext,
    record: &MetadataRegistryRecord,
) -> Result<u64, VisibilityError> {
    drive(EffectiveDatestampOperation::new(record.clone()), context).await
}

async fn rebuild_index(context: &DriverContext) -> Result<u64, VisibilityError> {
    drive(RebuildIndexOperation::new(), context).await
}

async fn pass_bounded(
    context: &DriverContext,
    bounds: PassBounds,
) -> Result<PassOutcome, VisibilityError> {
    drive(VisibilityPassOperation::bounded(bounds), context).await
}

fn actor() -> Actor {
    Actor {
        node_id: NodeId::from_bytes(&[1u8; 32]).expect("node id"),
        user_id: UserId::local(Ulid::from_bytes([2; 16]), REALM),
        realm_id: REALM,
    }
}

fn deny_policy(expression: &str) -> RequestPolicy {
    RequestPolicy {
        policy_id: Ulid::from_bytes([6u8; 16]),
        name: "oai".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    }
}

fn record(
    group_id: Ulid,
    document_id: Ulid,
    updated_at_ms: u64,
    public: bool,
) -> MetadataRegistryRecord {
    MetadataRegistryRecord {
        realm_id: REALM,
        group_id,
        document_id,
        document_path: format!("doc/{document_id}"),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &REALM,
            group_id,
            &format!("doc/{document_id}"),
            document_id,
        ),
        placement: PlacementRef {
            strategy_id: Ulid::nil(),
            shard: 0,
        },
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms,
        establishing_event_id: Ulid::from_bytes([8; 16]),
        last_event_id: Ulid::from_bytes([9; 16]),
    }
}

fn context() -> (DriverContext, tempfile::TempDir) {
    let (dir, context) = aruna_runner::testing::temp_context();
    (context, dir)
}

async fn write(context: &DriverContext, writes: Vec<(&'static str, Key, Value)>) {
    let event = context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        }))
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
}

async fn seed_realm(context: &DriverContext, policies: Vec<RequestPolicy>) {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 1);
    config.request_policies = policies;
    let target = aruna_core::document::DocumentTarget::RealmConfig { realm_id: REALM };
    write(
        context,
        vec![(
            target.storage_keyspace(),
            target.storage_key(),
            config.to_bytes(&actor()).unwrap().into(),
        )],
    )
    .await;
}

async fn seed_group(context: &DriverContext, group_id: Ulid, policies: Vec<RequestPolicy>) {
    let group = Group {
        display_name: "g".to_string(),
        group_id,
        realm_id: REALM,
        roles: HashSet::new(),
        owner: actor().user_id,
    };
    let auth = GroupAuthorizationDocument {
        group_id,
        roles: HashMap::new(),
        policies,
    };
    write(
        context,
        vec![
            (
                GROUP_KEYSPACE,
                ByteView::from(group_id.to_bytes().to_vec()),
                group.to_bytes(&actor()).unwrap().into(),
            ),
            (
                AUTH_KEYSPACE,
                ByteView::from(group_id.to_bytes().to_vec()),
                postcard::to_allocvec(&auth).unwrap().into(),
            ),
        ],
    )
    .await;
}

async fn seed_record(context: &DriverContext, record: &MetadataRegistryRecord) {
    let writes = create_outbox_entries(
        record,
        Some(&crate::tests::metadata::create_audit(record)),
        Ulid::generate(),
        None,
    )
    .unwrap();
    write(context, writes).await;
}

async fn seed_many(context: &DriverContext, group_id: Ulid, range: std::ops::Range<u64>) {
    for index in range {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&index.to_be_bytes());
        seed_record(
            context,
            &record(group_id, Ulid::from_bytes(bytes), 100 + index, true),
        )
        .await;
    }
}

// More than one budget of leading candidates denied after publication must
// not end the scan: the page continues and the later group still enumerates.
#[tokio::test]
async fn scan_passes_denied() {
    let (context, _dir) = context();
    let denied = Ulid::from_bytes([91; 16]);
    let allowed = Ulid::from_bytes([92; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, denied, Vec::new()).await;
    seed_group(&context, allowed, Vec::new()).await;
    seed_many(&context, denied, 0..(CANDIDATE_BUDGET as u64 + 8)).await;
    let first_allowed = CANDIDATE_BUDGET as u64 + 8;
    seed_many(&context, allowed, first_allowed..first_allowed + 3).await;
    rebuild_index(&context).await.unwrap();

    seed_group(
        &context,
        denied,
        vec![deny_policy("operation == 'metadata.read'")],
    )
    .await;

    let first = visible_page(&context, 0, u64::MAX, None, 10).await.unwrap();
    assert!(first.entries.is_empty());
    assert!(first.more);
    assert!(first.budget_hit);
    assert!(first.next_after.is_some());

    let second = visible_page(&context, 0, u64::MAX, first.next_after, 10)
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 3);
    assert!(!second.more);
    assert_eq!(
        earliest_visible(&context).await.unwrap(),
        Some(100 + first_allowed)
    );
}

// A page cut at `limit` inside one re-check batch must resume at its last
// kept entry, so the surplus is served next instead of being skipped.
#[tokio::test]
async fn limit_keeps_surplus() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([93; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    seed_many(&context, group_id, 0..6).await;
    rebuild_index(&context).await.unwrap();

    let mut after = None;
    let mut stamps = Vec::new();
    for _ in 0..6 {
        let page = visible_page(&context, 0, u64::MAX, after, 2).await.unwrap();
        stamps.extend(page.entries.iter().map(|(_, record)| record.updated_at_ms));
        after = page.next_after;
        if !page.more {
            break;
        }
    }
    assert_eq!(stamps, vec![100, 101, 102, 103, 104, 105]);
}

#[tokio::test]
async fn public_allowed_indexed() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([11; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    let public = record(group_id, Ulid::from_bytes([12; 16]), 100, true);
    let private = record(group_id, Ulid::from_bytes([13; 16]), 200, false);
    seed_record(&context, &public).await;
    seed_record(&context, &private).await;

    rebuild_index(&context).await.unwrap();
    let page = visible_page(&context, 0, u64::MAX, None, 10).await.unwrap();
    let ids: Vec<Ulid> = page
        .entries
        .iter()
        .map(|(_, record)| record.document_id)
        .collect();
    assert_eq!(ids, vec![public.document_id]);
}

#[tokio::test]
async fn denied_stays_hidden() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([21; 16]);
    seed_realm(&context, vec![deny_policy("operation == 'metadata.read'")]).await;
    seed_group(&context, group_id, Vec::new()).await;
    let denied = record(group_id, Ulid::from_bytes([22; 16]), 100, true);
    seed_record(&context, &denied).await;

    rebuild_index(&context).await.unwrap();
    let page = visible_page(&context, 0, u64::MAX, None, 10).await.unwrap();
    assert!(page.entries.is_empty());
}

// A policy that starts denying after the pass must not be served from the
// stale index; the reader re-checks every candidate.
#[tokio::test]
async fn recheck_drops_denied() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([31; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    let visible = record(group_id, Ulid::from_bytes([32; 16]), 100, true);
    seed_record(&context, &visible).await;
    rebuild_index(&context).await.unwrap();
    assert_eq!(
        visible_page(&context, 0, u64::MAX, None, 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );

    seed_group(
        &context,
        group_id,
        vec![deny_policy("operation == 'metadata.read'")],
    )
    .await;
    let page = visible_page(&context, 0, u64::MAX, None, 10).await.unwrap();
    assert!(page.entries.is_empty());
}

#[tokio::test]
async fn unbuilt_fails_closed() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([41; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    seed_record(
        &context,
        &record(group_id, Ulid::from_bytes([42; 16]), 100, true),
    )
    .await;

    assert!(matches!(
        visible_page(&context, 0, u64::MAX, None, 10).await,
        Err(VisibilityError::Unavailable)
    ));
    assert!(matches!(
        earliest_visible(&context).await,
        Err(MetadataApiError::ServiceUnavailable)
    ));
}

// Too many rows that opened together leave later rows unread, which may show an earlier date.
#[test]
fn spent_walk_early() {
    let mut walk = EarliestPublicOperation::new(REALM, None);
    let mut turn = walk.first();
    let opened = record(Ulid::nil(), Ulid::from_bytes([7; 16]), 900, true);
    for changed_ms in 1..=EARLIEST_PAGES as u64 {
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let key = position_cursor((changed_ms, opened.document_id));
        let first = (changed_ms == 1).then(|| (key.clone(), opened.clone()));
        let page = VisiblePage {
            entries: first.into_iter().collect(),
            next_after: Some(key),
            more: true,
            budget_hit: true,
        };
        let page = ChildOutcome::new(Ok::<_, MetadataApiError>(page));
        turn = walk.next(IoResult::Child(page));
    }
    assert_eq!(turn.ok(), Some(Next::Done(Some(EARLIEST_PAGES as u64))));
}

// Losing the realm policy state must not downgrade to serving the index.
#[tokio::test]
async fn loss_fails_closed() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([51; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    seed_record(
        &context,
        &record(group_id, Ulid::from_bytes([52; 16]), 100, true),
    )
    .await;
    rebuild_index(&context).await.unwrap();

    let target = aruna_core::document::DocumentTarget::RealmConfig { realm_id: REALM };
    let event = context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Delete {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            txn_id: None,
        }))
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));

    assert!(matches!(
        visible_page(&context, 0, u64::MAX, None, 10).await,
        Err(VisibilityError::Unavailable)
    ));
}

#[tokio::test]
async fn earliest_from_index() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([61; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    seed_record(
        &context,
        &record(group_id, Ulid::from_bytes([62; 16]), 50, false),
    )
    .await;
    seed_record(
        &context,
        &record(group_id, Ulid::from_bytes([63; 16]), 400, true),
    )
    .await;
    rebuild_index(&context).await.unwrap();

    assert_eq!(earliest_visible(&context).await.unwrap(), Some(400));
}

// An old document that opens late shows the time of its opening, which can be behind that of others.
#[tokio::test]
async fn earliest_after_opening() {
    let (context, _dir) = context();
    let group = Ulid::from_bytes([61; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group, Vec::new()).await;
    let old = record(group, Ulid::from_bytes([62; 16]), 10_000, true);
    let later = record(group, Ulid::from_bytes([63; 16]), 20_000, true);
    seed_record(&context, &later).await;
    rebuild_index(&context).await.unwrap();
    seed_record(&context, &old).await;
    rebuild_index(&context).await.unwrap();

    assert_eq!(earliest_visible(&context).await.unwrap(), Some(20_000));
}

// The state and all rows of a page are read in one snapshot, so a rebuild meanwhile ends no list.
#[test]
fn page_keeps_snapshot() {
    let page = VisiblePageOperation::new((0, u64::MAX), None, 1);
    assert_eq!(page.transaction(), TransactionMode::ReadSnapshot);
}

// A rebuild republishes into a new generation and drops the previous one, so
// a cursor minted before the flip still resumes in the right place.
#[tokio::test]
async fn rebuild_rotates_generation() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([71; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(&context, group_id, Vec::new()).await;
    for seed in 0..3u8 {
        seed_record(
            &context,
            &record(
                group_id,
                Ulid::from_bytes([80 + seed; 16]),
                100 + seed as u64,
                true,
            ),
        )
        .await;
    }
    assert_eq!(rebuild_index(&context).await.unwrap(), 1);
    let first = visible_page(&context, 0, u64::MAX, None, 1).await.unwrap();
    let cursor = first.entries.last().map(|(key, _)| key.clone());

    seed_record(
        &context,
        &record(group_id, Ulid::from_bytes([83; 16]), 103, true),
    )
    .await;
    assert_eq!(rebuild_index(&context).await.unwrap(), 2);
    let page = visible_page(&context, 0, u64::MAX, cursor, 10)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 3);
}

fn small_bounds() -> PassBounds {
    PassBounds {
        batch: 4,
        batches: 1,
        prune: 4,
    }
}

async fn index_keys(context: &DriverContext) -> Vec<Vec<u8>> {
    let mut start = IterStart::At(index_key(0, 0, Ulid::nil()));
    let mut keys = Vec::new();
    loop {
        let event = context
            .storage_handle
            .send_effect(scan_effect(start.clone(), SCAN_BATCH))
            .await;
        let (batch, next) = parse_storage_scan(event).unwrap();
        keys.extend(batch.into_iter().map(|(key, _)| key.as_ref().to_vec()));
        match next {
            Some(next) => start = IterStart::After(next),
            None => break,
        }
    }
    keys
}

async fn seed_realm_group(context: &DriverContext, group_id: Ulid, count: u64) {
    seed_realm(context, Vec::new()).await;
    seed_group(context, group_id, Vec::new()).await;
    seed_many(context, group_id, 0..count).await;
}

// One pass yields at its bound instead of walking the whole registry, so
// shutdown is observed within a fixed amount of work.
#[tokio::test]
async fn pass_yields_bound() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([94; 16]);
    seed_realm_group(&context, group_id, 20).await;

    assert_eq!(
        pass_bounded(&context, small_bounds()).await.unwrap(),
        PassOutcome::Continue
    );
    let state = read_state(&context).await.unwrap().unwrap();
    assert!(!state.ready);
    assert!(state.pass.is_some_and(|pass| pass.cursor.is_some()));
    assert!(matches!(
        visible_page(&context, 0, u64::MAX, None, 10).await,
        Err(VisibilityError::Unavailable)
    ));
}

// A pass over an unchanged registry must publish nothing, so steady state
// costs no index writes at all.
#[tokio::test]
async fn steady_rewrites_nothing() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([97; 16]);
    seed_realm_group(&context, group_id, 20).await;
    let generation = rebuild_index(&context).await.unwrap();
    let before = index_keys(&context).await;
    assert_eq!(before.len(), 20);

    assert_eq!(rebuild_index(&context).await.unwrap(), generation);
    assert_eq!(index_keys(&context).await, before);

    // A real change still publishes, and the superseded rows are pruned.
    seed_many(&context, group_id, 20..21).await;
    assert_eq!(rebuild_index(&context).await.unwrap(), generation + 1);
    let after = index_keys(&context).await;
    assert_eq!(after.len(), 21);
    assert!(
        after
            .iter()
            .all(|key| parse_index_key(key).unwrap().0 == generation + 1)
    );
}

// A policy change alone is a change of the visible set.
#[tokio::test]
async fn policy_change_republishes() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([98; 16]);
    seed_realm_group(&context, group_id, 5).await;
    let generation = rebuild_index(&context).await.unwrap();
    assert_eq!(index_keys(&context).await.len(), 5);

    seed_group(
        &context,
        group_id,
        vec![deny_policy("operation == 'metadata.read'")],
    )
    .await;
    assert_eq!(rebuild_index(&context).await.unwrap(), generation + 1);
    assert!(index_keys(&context).await.is_empty());
}

#[tokio::test]
async fn newly_allowed_record() {
    let (context, _dir) = context();
    let group_id = Ulid::from_bytes([99; 16]);
    seed_realm(&context, Vec::new()).await;
    seed_group(
        &context,
        group_id,
        vec![deny_policy("operation == 'metadata.read'")],
    )
    .await;
    let record = record(group_id, Ulid::from_bytes([100; 16]), 100, true);
    seed_record(&context, &record).await;
    rebuild_index(&context).await.unwrap();

    let exposed_after = unix_timestamp_millis();
    seed_group(&context, group_id, Vec::new()).await;
    rebuild_index(&context).await.unwrap();

    let page = visible_page(&context, exposed_after, u64::MAX, None, 10)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    let effective = page.entries[0].1.updated_at_ms;
    assert!(effective >= exposed_after);
    assert_eq!(
        effective_datestamp(&context, &record).await.unwrap(),
        effective
    );
}

#[test]
fn index_key_roundtrips() {
    let document_id = Ulid::from_bytes([3; 16]);
    let key = index_key(7, 1_234, document_id);
    assert_eq!(
        parse_index_key(key.as_ref()).unwrap(),
        (7, 1_234, document_id)
    );
    assert!(parse_index_key(&[0u8; 24]).is_err());
    assert_eq!(index_datestamp(&1_234u64.to_be_bytes()).unwrap(), 1_234);
    assert!(index_datestamp(&[0u8; 7]).is_err());
}

#[test]
fn cursor_rebases_generation() {
    let document_id = Ulid::from_bytes([4; 16]);
    let old = index_key(1, 900, document_id);
    let rebased = rebase_cursor(&old, 5).unwrap();
    assert_eq!(rebased.as_ref(), index_key(5, 900, document_id).as_ref());
}

// Ordering must be generation-major then datestamp so a published generation
// is one contiguous range.
#[test]
fn keys_order_generation() {
    let document_id = Ulid::from_bytes([5; 16]);
    assert!(index_key(1, u64::MAX, document_id).as_ref() < index_key(2, 0, document_id).as_ref());
    assert!(index_key(2, 1, document_id).as_ref() < index_key(2, 2, document_id).as_ref());
}
