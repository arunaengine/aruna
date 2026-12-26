//! Tests matching: grants narrow the match, also for sync events, own writes start nothing, pages
//! commit with their rows, the bound and stale rows count gaps, and a user node keeps no journal.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::plugin_installs::PluginInstall;
use aruna_core::plugin_runs::SourceKind;
use aruna_core::structs::identity::realm::RealmId;

use super::*;
use crate::plugins::calls::*;
use crate::plugins::rows::tests::child_result;
use crate::plugins::rows::tests::page_result;
use aruna_core::plugin_runs::EVENTS_QUEUED;
use aruna_core::plugin_runs::journal_key;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_test_harness::plugins::Fixture;
use aruna_test_harness::plugins::artifacts::installed;
#[allow(unused_imports)]
use aruna_test_harness::plugins::flows::matcher::{config, forwarded, journal};
use aruna_test_harness::plugins::rows::Txn;
use aruna_test_harness::plugins::{created, scoped, synced};

pub(crate) async fn gap(
    fixture: &Fixture,
    install: &PluginInstall,
    reason: GapReason,
) -> Option<GapRow> {
    let key = gap_key(install.install_id, SourceKind::DatasetCreated, reason);
    let txn = Txn::direct(&fixture.ctx);
    let row = txn.read(PLUGIN_GAPS_KEYSPACE, &key).await.unwrap();
    row.map(|bytes| decode(&bytes).unwrap())
}

async fn pending(fixture: &Fixture) -> usize {
    let txn = Txn::direct(&fixture.ctx);
    txn.scan(EVENT_JOURNAL_KEYSPACE, &[PENDING_ROW])
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn narrowed_grants() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let (_, base) = created(&install, "A");
    let (inside, outside) = (created(&install, "A/one").0, created(&install, "B/two").0);
    let narrowed = scoped(vec![format!("{base}/A/**")]);
    let auth = fixture.auth();
    let install = set_grants(
        &fixture.ctx,
        &fixture.actor,
        &auth,
        install.install_id,
        &narrowed,
    )
    .await
    .unwrap();
    journal(&fixture, &inside).await;
    journal(&fixture, &outside).await;
    let local = fixture.actor.node_id;
    let read = match_journal(
        &fixture.ctx,
        &config(&fixture).await,
        local,
        (10, EVENTS_QUEUED),
    )
    .await;
    assert_eq!(read.unwrap(), 2);
    assert_eq!(forwarded(&fixture, &install).await, ["A/one"]);
    assert_eq!(pending(&fixture).await, 0);
}

#[tokio::test]
async fn narrowed_sync() {
    // A sync event under the granted prefix is matched; one under another prefix is not.
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let base = install.grants["read"][0].strip_suffix("/**").unwrap();
    let narrowed = scoped(vec![format!("{base}/data/raw/**")]);
    let (inside, outside) = (Ulid::from_parts(1, 1), Ulid::from_parts(2, 2));
    let events = [
        synced(&install, "raw/runs/", inside),
        synced(&install, "other/", outside),
    ];
    let auth = fixture.auth();
    let id = install.install_id;
    let install = (set_grants(&fixture.ctx, &fixture.actor, &auth, id, &narrowed).await).unwrap();
    for event in &events {
        journal(&fixture, event).await;
    }
    let local = fixture.actor.node_id;
    let read = match_journal(
        &fixture.ctx,
        &config(&fixture).await,
        local,
        (10, EVENTS_QUEUED),
    )
    .await;
    assert_eq!(read.unwrap(), 2);
    assert_eq!(forwarded(&fixture, &install).await, [inside.to_string()]);
}

#[tokio::test]
async fn rows_commit_once() {
    // A matched page leaves no pending row, so a restart matches each event once.
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let (local, config) = (fixture.actor.node_id, config(&fixture).await);
    journal(&fixture, &created(&install, "D1").0).await;
    match_journal(&fixture.ctx, &config, local, (10, EVENTS_QUEUED))
        .await
        .unwrap();
    // Rows of one millisecond have no set order, so the later event gets a later time.
    let mut later = created(&install, "D2").0;
    (later.journaled_ms, later.anchor_ms) = (2, 2);
    journal(&fixture, &later).await;
    assert_eq!(
        match_journal(&fixture.ctx, &config, local, (10, EVENTS_QUEUED)).await,
        Ok(1)
    );
    assert_eq!(
        match_journal(&fixture.ctx, &config, local, (10, EVENTS_QUEUED)).await,
        Ok(0)
    );
    assert_eq!(forwarded(&fixture, &install).await, ["D1", "D2"]);
}

#[tokio::test]
async fn bound_and_stale() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let (local, config) = (fixture.actor.node_id, config(&fixture).await);
    let now = JOURNAL_RETENTION_MS + 100;
    for (resource, journaled_ms) in [("D1", now - 2), ("D2", now - 1), ("D3", now), ("D0", 50)] {
        let mut event = created(&install, resource).0;
        (event.journaled_ms, event.anchor_ms) = (journaled_ms, journaled_ms);
        journal(&fixture, &event).await;
    }
    let read = match_journal(&fixture.ctx, &config, local, (now, 2)).await;
    assert_eq!(read.unwrap(), 4);
    assert_eq!(forwarded(&fixture, &install).await, ["D1", "D2"]);
    let full = gap(&fixture, &install, GapReason::Full).await.unwrap();
    assert_eq!((full.count, full.sequence, full.latest_ms), (1, 1, now));
    let stale = gap(&fixture, &install, GapReason::Pruned).await.unwrap();
    assert_eq!((stale.count, stale.earliest_ms), (1, 50));
}

#[tokio::test]
async fn concurrent_journal_matched() {
    // Uploads journal rows while the matcher runs: no page conflicts, and each event is
    // forwarded exactly once.
    const EVENTS: u64 = 120;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let (local, config) = (fixture.actor.node_id, config(&fixture).await);
    let written = std::cell::Cell::new(false);
    let writer = async {
        for index in 1..=EVENTS {
            let mut event = created(&install, &format!("D{index:03}")).0;
            (event.journaled_ms, event.anchor_ms) = (index, index);
            journal(&fixture, &event).await;
            tokio::task::yield_now().await;
        }
        written.set(true);
    };
    let matcher = async {
        let mut matched = 0;
        loop {
            let done = written.get();
            let bounds = (EVENTS + 10, 1_000);
            let read = match_journal(&fixture.ctx, &config, local, bounds).await;
            matched += read.expect("a page never loses a conflict to new rows");
            if done && pending(&fixture).await == 0 {
                return matched;
            }
            tokio::task::yield_now().await;
        }
    };
    let ((), matched) = tokio::join!(writer, matcher);
    assert_eq!(matched, EVENTS as usize);
    let expected: Vec<String> = (1..=EVENTS).map(|index| format!("D{index:03}")).collect();
    assert_eq!(forwarded(&fixture, &install).await, expected);
}

#[tokio::test]
async fn user_node_clears() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let mut config = config(&fixture).await;
    let local = fixture.actor.node_id.to_string();
    let node = config.nodes.iter_mut().find(|node| node.node_id == local);
    node.unwrap().kind = RealmNodeKind::User {
        owner: fixture.actor.user_id,
    };
    journal(&fixture, &created(&install, "D1").0).await;
    let read = match_journal(
        &fixture.ctx,
        &config,
        fixture.actor.node_id,
        (10, EVENTS_QUEUED),
    )
    .await;
    assert_eq!(read.unwrap(), 1);
    assert!(forwarded(&fixture, &install).await.is_empty());
    let txn = Txn::direct(&fixture.ctx);
    let kept = txn.scan(EVENT_JOURNAL_KEYSPACE, &[]).await.unwrap();
    assert!(kept.is_empty());
}

#[test]
fn sync_matches_kind() {
    // A sync trigger matches its own kind on a covered path, and no other kind.
    let group_id = Ulid::from_parts(1, 1);
    let target = Target {
        install_id: Ulid::from_parts(2, 2),
        group_id,
        revision: 1,
        coverage: BTreeMap::from([(TriggerKind::SyncCompleted, BTreeSet::from(["/**".into()]))]),
        account: UserId::local(Ulid::from_parts(2, 2), RealmId::from_bytes([1u8; 32])),
    };
    for (kind, matched) in [
        (SourceKind::DatasetCreated, false),
        (SourceKind::DataUploaded, false),
        (SourceKind::SyncFailed, false),
        (SourceKind::SyncCompleted, true),
    ] {
        let event = SourceEvent {
            kind,
            group_id,
            path: "/r/g/x/data/n/b/k".into(),
            resource: "k".into(),
            revision: "v".into(),
            source: "s".into(),
            anchor_ms: 1,
            journaled_ms: 1,
            actor: None,
        };
        assert_eq!(target.matches(&event), matched, "{kind:?}");
    }
}

#[tokio::test]
async fn own_changes_skipped() {
    // A dataset write of the install's own account starts no run of it; one by anyone else does.
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let (mut own, _) = created(&install, "A/own");
    let (mut other, _) = created(&install, "A/other");
    for event in [&mut own, &mut other] {
        event.kind = SourceKind::DatasetUpdated;
        event.source = format!("dataset_updated/{}", event.resource);
    }
    (own.actor, other.actor) = (Some(install.account), Some(fixture.actor.user_id));
    journal(&fixture, &own).await;
    journal(&fixture, &other).await;
    let local = fixture.actor.node_id;
    let read = match_journal(
        &fixture.ctx,
        &config(&fixture).await,
        local,
        (10, EVENTS_QUEUED),
    )
    .await;
    assert_eq!(read.unwrap(), 2);
    assert_eq!(forwarded(&fixture, &install).await, ["A/other"]);
}

/// A created dataset event of a fixed group at `anchor_ms`.
fn plain_event(anchor_ms: u64) -> SourceEvent {
    SourceEvent {
        kind: SourceKind::DatasetCreated,
        group_id: Ulid::from_parts(1, 9),
        path: "/r/g/x/meta/a@d".into(),
        resource: "d".into(),
        revision: "e".into(),
        source: format!("dataset_created/{anchor_ms}"),
        actor: None,
        anchor_ms,
        journaled_ms: anchor_ms,
    }
}

#[test]
fn outbox_counts_gaps() {
    let install = Ulid::from_parts(1, 1);
    let mut outbox = Outbox::new(9, BTreeMap::from([(install, 1)]));
    outbox
        .offer((install, 1), b"j1", &plain_event(5), false, 2)
        .unwrap();
    // The bound is reached, then a stale row counts too.
    outbox
        .offer((install, 1), b"j2", &plain_event(6), false, 2)
        .unwrap();
    outbox
        .offer((install, 1), b"j3", &plain_event(4), true, 2)
        .unwrap();
    outbox.lost_range(
        install,
        (SourceKind::DataUploaded, GapReason::Pruned),
        (1, 3),
    );
    let IoCall::Read(reads) = outbox.gap_ask() else {
        panic!("gap rows are read once each");
    };
    assert_eq!(reads.len(), 3);
    let full = gap_key(install, SourceKind::DatasetCreated, GapReason::Full);
    let mut kept = GapRow::new(SourceKind::DatasetCreated, GapReason::Full);
    kept.add(1);
    let values: Vec<_> = (reads.iter())
        .map(|(_, key)| (**key == *full).then(|| encode(&kept).unwrap()))
        .collect();
    let rows = outbox.rows(values).unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].0, PLUGIN_OUTBOX_KEYSPACE);
    let counted: GapRow = (rows.iter())
        .find(|(_, key, _)| key.to_vec() == full)
        .map(|(_, _, value)| decode(value).unwrap())
        .unwrap();
    assert_eq!(
        (counted.count, counted.earliest_ms, counted.latest_ms),
        (2, 1, 6)
    );
    let short = Outbox::new(9, BTreeMap::new());
    assert!(Outbox::new(9, BTreeMap::new()).rows(vec![None]).is_err());
    assert_eq!(short.rows(Vec::new()).unwrap(), Vec::new());
}

#[test]
fn counting_pages() {
    let (first, second) = (Ulid::from_parts(1, 1), Ulid::from_parts(1, 2));
    let mut counting = Counting::new(BTreeSet::from([first, second]), 5);
    let Some(IoCall::Page { prefix, limit, .. }) = counting.ask() else {
        panic!("each install's queue is counted");
    };
    assert_eq!((prefix.to_vec(), limit), (first.to_bytes().to_vec(), 5));
    counting
        .take(page_result(vec![(vec![1], Vec::new())], None))
        .unwrap();
    counting.take(page_result(Vec::new(), None)).unwrap();
    assert_eq!(counting.ask(), None);
    assert!(counting.take(page_result(Vec::new(), None)).is_err());
    assert_eq!(
        counting.counted(),
        BTreeMap::from([(first, 1), (second, 0)])
    );
}

#[test]
fn user_pending_dropped() {
    let event = plain_event(5);
    let pending = journal_key(PENDING_ROW, 5, Ulid::from_parts(3, 3));
    let gone = journal_key(PENDING_ROW, 5, Ulid::from_parts(3, 4));
    let mut plan = MatchPage {
        targets: Vec::new(),
        keep: false,
        now_ms: 9,
        bound: 2,
        keys: vec![pending.clone(), gone],
        phase: MatchPhase::Reading,
    };
    // Only the scanned keys are read, so a row journaled meanwhile cannot conflict the page.
    let Next::Call(IoCall::Read(reads)) = plan.first().unwrap() else {
        panic!("the page reads its scanned keys");
    };
    assert_eq!(reads.len(), 2);
    // A user node keeps no journal: nothing to count, no gap to read and no row to write. A row
    // another page matched meanwhile is gone and is skipped.
    let values = IoResult::Values(vec![Some(event.to_bytes().unwrap().into()), None]);
    let Next::Call(IoCall::Delete(keys)) = plan.next(values).unwrap() else {
        panic!("the pending, kept and source rows go");
    };
    assert_eq!(keys.len(), 3);
    assert_eq!(keys[0], (EVENT_JOURNAL_KEYSPACE, pending.into()));
    assert_eq!(plan.next(IoResult::Done).unwrap(), Next::Done(1));
    // A finished run's trigger fields go with its automation pending row.
    let run = SourceEvent {
        kind: SourceKind::RunFinished,
        ..plain_event(6)
    };
    let pending = journal_key(PENDING_ROW, 6, Ulid::from_parts(3, 5));
    let mut plan = match_page((&[], false), 9, 2, vec![pending.clone()]);
    plan.first().unwrap();
    let values = IoResult::Values(vec![Some(run.to_bytes().unwrap().into())]);
    let Next::Call(IoCall::Delete(keys)) = plan.next(values).unwrap() else {
        panic!("the run's journal rows go");
    };
    let finished = finished_run_key(&pending);
    assert!(keys.contains(&(EVENT_JOURNAL_KEYSPACE, finished.into())));
    // Keys that are all gone read nothing more.
    let mut empty = match_page((&[], true), 9, 2, vec![vec![PENDING_ROW, 1]]);
    assert!(matches!(empty.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(
        empty.next(IoResult::Values(vec![None])).unwrap(),
        Next::Done(0)
    );
}

#[test]
fn journal_reads_pages() {
    let rows = |count: usize| -> Rows {
        (0..count)
            .map(|index| (vec![PENDING_ROW, index as u8], Vec::new()))
            .collect()
    };
    let mut matching = MatchJournal::new((Vec::new(), true), 5, 9);
    // Each page is scanned outside the transaction, then matched as a child.
    assert!(matches!(
        matching.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let full = matching.next(page_result(rows(JOURNAL_PAGE), None));
    assert!(matches!(full, Ok(Next::Call(IoCall::Child(_)))));
    let again = matching.next(child_result(Ok::<usize, StoreError>(JOURNAL_PAGE)));
    assert!(matches!(again, Ok(Next::Call(IoCall::Page { .. }))));
    let last = matching.next(page_result(rows(3), None));
    assert!(matches!(last, Ok(Next::Call(IoCall::Child(_)))));
    let done = matching.next(child_result(Ok::<usize, StoreError>(3)));
    assert_eq!(done, Ok(Next::Done(JOURNAL_PAGE + 3)));
    let mut failed = MatchJournal::new((Vec::new(), true), 5, 9);
    let _ = failed.first();
    let _ = failed.next(page_result(rows(1), None));
    let error = StoreError::Message("down".into());
    let refused = failed.next(child_result(Err::<usize, _>(error.clone())));
    assert_eq!(refused, Err(error));
    let mut idle = MatchJournal::new((Vec::new(), true), 5, 9);
    let _ = idle.first();
    assert_eq!(idle.next(page_result(Vec::new(), None)), Ok(Next::Done(0)));
}

#[test]
fn journal_bounds_pages() {
    let full = || -> Rows {
        (0..JOURNAL_PAGE)
            .map(|index| (vec![PENDING_ROW, index as u8], Vec::new()))
            .collect()
    };
    let mut matching = MatchJournal::new((Vec::new(), true), 5, 9);
    assert!(matches!(
        matching.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    for page in 0..MATCH_PAGES {
        let matched = matching.next(page_result(full(), None));
        assert!(matches!(matched, Ok(Next::Call(IoCall::Child(_)))));
        let done = matching.next(child_result(Ok::<usize, StoreError>(JOURNAL_PAGE)));
        if page + 1 < MATCH_PAGES {
            assert!(matches!(done, Ok(Next::Call(IoCall::Page { .. }))));
        } else {
            assert_eq!(done, Ok(Next::Done(MATCH_PAGES * JOURNAL_PAGE)));
        }
    }
}

#[test]
fn own_upload_skipped() {
    // An upload by the subscriber's own account never triggers its own data_uploaded match.
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_parts(1, 1);
    let account = UserId::local(Ulid::from_parts(2, 2), realm_id);
    let other = UserId::local(Ulid::from_parts(3, 3), realm_id);
    let node = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let target = Target {
        install_id: Ulid::from_parts(2, 2),
        group_id,
        revision: 1,
        coverage: BTreeMap::from([(TriggerKind::DataUploaded, BTreeSet::from(["/**".into()]))]),
        account,
    };
    let scope = (realm_id, group_id, node);
    let ver = Ulid::from_parts(5, 5);
    let own = SourceEvent::data_uploaded(scope, ("b", "k"), ver, Some(account), 1);
    let foreign = SourceEvent::data_uploaded(scope, ("b", "k"), ver, Some(other), 1);
    let unknown = SourceEvent::data_uploaded(scope, ("b", "k"), ver, None, 1);
    assert!(!target.matches(&own));
    assert!(target.matches(&foreign));
    assert!(target.matches(&unknown));
}
