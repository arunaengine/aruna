//! Tests visible document listing: lifecycle filters, large realms, policy visibility and order.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::export::{seed_policy_docs, seed_registry, write_entry, write_pending_marker};
use super::query::named_crate;
use super::*;
use crate::metadata::api::export::VisibleRecordOperation;
use crate::metadata::live_records::LiveRecordsOperation;
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::text_search::LocalSearchOperation;
use aruna_core::keyspaces::DOCUMENT_LIFECYCLE_KEYSPACE;
use aruna_core::keyspaces::GRAPH_LIFECYCLE_KEYSPACE;
use aruna_core::metadata::GraphLifecycleRecord;
use aruna_core::metadata::MetadataLifecycleRecord;
use aruna_core::storage_entries::document_lifecycle_key;
use aruna_core::storage_entries::graph_lifecycle_key;
use aruna_core::storage_entries::registry_write_entries;
use aruna_core::structured_id::StructuredId;
use aruna_runner::driver::drive;
use aruna_runner::testing::{send_metadata_effect, write_entries};

#[tokio::test]
async fn filters_graph_delete() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let live = public_record(group_id, Ulid::generate());
    let deleted = public_record(group_id, Ulid::generate());
    let tombstone = GraphLifecycleRecord::deleted(
        deleted.graph_iri.clone(),
        deleted.realm_id,
        deleted.group_id,
        deleted.document_id,
        2,
    );
    write_entry(
        &test,
        graph_lifecycle_entry(&tombstone).expect("lifecycle entry"),
    )
    .await;

    let records = drive(
        LiveRecordsOperation::new(vec![live.clone(), deleted], None),
        &test.context,
    )
    .await
    .expect("lifecycle filter succeeds");
    assert_eq!(records, vec![live]);
}

#[tokio::test]
async fn filters_document_delete() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let deleted = public_record(group_id, Ulid::generate());
    let tombstone = GraphLifecycleRecord::deleted(
        deleted.graph_iri.clone(),
        deleted.realm_id,
        deleted.group_id,
        deleted.document_id,
        2,
    );
    let lifecycle = aruna_core::metadata::MetadataLifecycleRecord::Delete {
        event: aruna_core::metadata::MetadataDeleteRecord {
            event_id: Ulid::generate(),
            tombstone,
            deleted_after_id: deleted.last_event_id,
        },
    };
    write_entry(
        &test,
        document_lifecycle_entry(&lifecycle).expect("lifecycle entry"),
    )
    .await;

    let records = drive(
        LiveRecordsOperation::new(vec![deleted], None),
        &test.context,
    )
    .await
    .expect("lifecycle filter succeeds");
    assert!(records.is_empty());
}

#[tokio::test]
async fn rejects_bad_lifecycle() {
    let test = metadata_test();
    let record = public_record(Ulid::generate(), Ulid::generate());
    write_entry(
        &test,
        (
            GRAPH_LIFECYCLE_KEYSPACE,
            graph_lifecycle_key(&record.graph_iri),
            ByteView::from(vec![1u8]),
        ),
    )
    .await;

    assert!(
        drive(LiveRecordsOperation::new(vec![record], None), &test.context)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn foreign_lifecycle_rejected() {
    // A well-formed lifecycle entry that belongs to another document must
    // not be allowed to decide this record's visibility.
    let test = metadata_test();
    let graph_record = public_record(Ulid::generate(), Ulid::generate());
    let document_record = public_record(Ulid::generate(), Ulid::generate());
    let stranger = public_record(Ulid::generate(), Ulid::generate());
    let tombstone = GraphLifecycleRecord::deleted(
        stranger.graph_iri.clone(),
        stranger.realm_id,
        stranger.group_id,
        stranger.document_id,
        2,
    );
    write_entry(
        &test,
        (
            GRAPH_LIFECYCLE_KEYSPACE,
            graph_lifecycle_key(&graph_record.graph_iri),
            ByteView::from(postcard::to_allocvec(&tombstone).expect("tombstone encodes")),
        ),
    )
    .await;
    let lifecycle = MetadataLifecycleRecord::Delete {
        event: aruna_core::metadata::MetadataDeleteRecord {
            event_id: Ulid::generate(),
            tombstone,
            deleted_after_id: stranger.last_event_id,
        },
    };
    write_entry(
        &test,
        (
            DOCUMENT_LIFECYCLE_KEYSPACE,
            document_lifecycle_key(document_record.document_id),
            ByteView::from(postcard::to_allocvec(&lifecycle).expect("lifecycle encodes")),
        ),
    )
    .await;

    assert!(
        drive(
            LiveRecordsOperation::new(vec![graph_record], None),
            &test.context
        )
        .await
        .is_err()
    );
    assert!(
        drive(
            LiveRecordsOperation::new(vec![document_record], None),
            &test.context
        )
        .await
        .is_err()
    );
}

/// Stores `documents` documents, `deleted` ones with an entry and a deletion mark and `pending`
/// creates that wait for their projection, spread over `groups` groups. The last of the documents
/// and the last deleted one have a graph. Answers the live documents, the newest first.
async fn seed_realm(
    test: &MetadataTest,
    [documents, deleted, pending, groups]: [usize; 4],
) -> Vec<Ulid> {
    let groups: Vec<_> = (0..groups).map(|_| Ulid::generate()).collect();
    for group_id in &groups {
        seed_policy_docs(test, *group_id).await;
    }
    let record = |index: usize| {
        let document_id = Ulid::from_parts(1_700_000_000_000 + index as u64, index as u128);
        public_record(groups[index % groups.len()], document_id)
    };
    let mut entries = Vec::new();
    for index in 0..documents + deleted {
        entries.extend(registry_write_entries(&record(index)).expect("registry entries"));
    }
    for index in documents..documents + deleted {
        let gone = record(index);
        let (realm_id, group_id) = (gone.realm_id, gone.group_id);
        let mark =
            GraphLifecycleRecord::deleted(gone.graph_iri, realm_id, group_id, gone.document_id, 2);
        entries.push(graph_lifecycle_entry(&mark).expect("lifecycle entry"));
    }
    write_entries(&test.context.storage_handle, entries).await;
    if deleted > 0 {
        let gone = named_crate(&record(documents + deleted - 1), "vanished");
        send_metadata_effect(&test.context, gone).await;
    }
    let last = named_crate(&record(documents - 1), "reachable");
    send_metadata_effect(&test.context, last).await;
    let waiting = documents + deleted..documents + deleted + pending;
    for index in waiting.clone() {
        write_pending_marker(test, &record(index)).await;
    }
    let live = (0..documents).chain(waiting);
    live.rev().map(|index| record(index).document_id).collect()
}

// A realm may hold more documents, deletion marks, waiting creates or groups than one read takes.
// Search, query and listing still answer with what is behind the first read.
#[tokio::test]
async fn large_realm_answers() {
    let many = 1_025;
    for amounts in [
        [many, 0, 0, 1],
        [1, many, 0, 1],
        [1, 0, many, 1],
        [many, 0, 0, many],
    ] {
        let test = metadata_test();
        let live = seed_realm(&test, amounts).await;
        let list = || {
            let request = ListVisibleRequest {
                group_id: None,
                path_prefix: None,
                include_summary: false,
                limit: Some(MAX_METADATA_LIMIT),
                offset: None,
                after: None,
                order: MetadataListOrder::Recent,
                auth: None,
                bearer_token: None,
            };
            drive(
                ListVisibleOperation::new((TEST_REALM_ID, None), request),
                &test.context,
            )
        };
        // Nothing has filled the cache of the entries before the first list.
        let uncached = list().await;
        let graphs = test.context.graph_handle.as_ref().expect("graph handle");
        graphs.flush_search_updates().await.expect("search index");
        let caller = (TEST_REALM_ID, None);
        let words = ("reachable vanished".to_string(), 5);
        let search = LocalSearchOperation::new(caller.clone(), (None, None), words, None);
        let hits = drive(search, &test.context).await;
        let hits = hits.unwrap_or_else(|error| panic!("{amounts:?}, search: {error}"));
        let found: Vec<_> = hits.iter().map(|hit| hit.title.as_str()).collect();
        assert_eq!(found, ["reachable"], "{amounts:?}");
        let query = "SELECT ?name WHERE { ?s <http://schema.org/name> ?name }".to_string();
        let names = drive(LocalQueryOperation::new(caller, None, query), &test.context).await;
        let name = BTreeMap::from([("name".to_string(), "\"reachable\"".to_string())]);
        let expected = MetadataQueryResults::Solutions(vec![name]);
        assert_eq!(names, Ok(expected), "{amounts:?}");
        for page in [uncached, list().await] {
            let page = page.unwrap_or_else(|error| panic!("{amounts:?}, list: {error}"));
            // The estimate counts entries, if the groups are not too many. A waiting create has none
            // yet, and a deletion takes the entry along but for this test.
            let entries = (amounts[0] + amounts[1]).max(page.documents.len());
            let estimate = (amounts[3] < many).then_some(entries);
            assert_eq!(page.total_estimate, estimate, "{amounts:?}");
            let documents = page.documents.iter();
            let shown: Vec<_> = documents.map(|listed| listed.record.document_id).collect();
            assert_eq!(shown, live[..live.len().min(page.limit)], "{amounts:?}");
        }
    }
}

// The page window must not truncate the estimate, and paging must not move it.
#[tokio::test]
async fn estimate_beyond_page() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let seeded = ESTIMATE_MIN_LIMIT + 2;
    for _ in 0..seeded {
        seed_registry(&test, &public_record(group_id, Ulid::generate())).await;
    }

    let page = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(ESTIMATE_MIN_LIMIT),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(page.documents.len(), ESTIMATE_MIN_LIMIT);
    assert_eq!(page.total_returned, ESTIMATE_MIN_LIMIT);
    assert_eq!(page.total_estimate, Some(seeded));

    let tail = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(ESTIMATE_MIN_LIMIT),
                after: None,
                offset: Some(seeded - 1),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(tail.documents.len(), 1);
    assert_eq!(tail.total_estimate, Some(seeded));
}

// A targeted lookup must not pay for the realm-wide estimate scan, and
// must report the estimate as absent rather than as a truncated count.
#[tokio::test]
async fn lookup_omits_estimate() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    for _ in 0..3 {
        seed_registry(&test, &public_record(group_id, Ulid::generate())).await;
    }

    let lookup = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(ESTIMATE_MIN_LIMIT - 1),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(lookup.total_returned, 3);
    assert_eq!(lookup.total_estimate, None);

    let browse = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(ESTIMATE_MIN_LIMIT),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(browse.total_estimate, Some(3));
}

// Anonymous callers collect no rules, so only public records count.
#[tokio::test]
async fn estimate_skips_private() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let readable = public_record(group_id, Ulid::generate());
    seed_registry(&test, &readable).await;
    let mut private = public_record(group_id, Ulid::generate());
    private.public = false;
    seed_registry(&test, &private).await;

    let result = drive(
        ListVisibleOperation::new((TEST_REALM_ID, None), summary_request(group_id, false)),
        &test.context,
    )
    .await
    .expect("listing succeeds");

    assert_eq!(result.documents.len(), 1);
    assert_eq!(result.documents[0].record.document_id, readable.document_id);
    assert_eq!(result.total_estimate, Some(1));
}

#[tokio::test]
async fn cross_shard_unknown() {
    // Local listings cannot resolve claims that may live on another shard.
    let test = metadata_test();
    let group_id = Ulid::generate();
    let mut first = public_record(group_id, Ulid::generate());
    let mut second = public_record(group_id, Ulid::generate());
    second.document_path = first.document_path.clone();
    second.permission_path = MetadataRegistryRecord::permission_path_for(
        &TEST_REALM_ID,
        group_id,
        &second.document_path,
        second.document_id,
    );
    let claims = [&first, &second]
        .into_iter()
        .map(|record| PathClaimRecord {
            document_id: MetaResourceId::from_bytes(record.document_id.to_bytes()).unwrap(),
            establishing_event_id: record.establishing_event_id,
            requested_path: record.document_path.clone(),
        })
        .collect::<Vec<_>>();
    let resolution = aruna_core::structs::path_claim::resolve_path_claim(&claims).unwrap();
    let winner_id = resolution.winner.document_id.as_ulid();
    let loser_id = resolution.conflicts[0].document_id.as_ulid();
    first.public = first.document_id == loser_id;
    second.public = second.document_id == loser_id;
    seed_registry(&test, &first).await;
    seed_registry(&test, &second).await;

    let listed = drive(
        ListVisibleOperation::new((TEST_REALM_ID, None), summary_request(group_id, false)),
        &test.context,
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert_eq!(listed.documents[0].record.document_id, loser_id);
    assert_ne!(winner_id, loser_id);
}

#[test]
fn anonymous_limit_clamped() {
    assert_eq!(effective_list_limit(None, true), LIST_METADATA_LIMIT);
    assert_eq!(
        effective_list_limit(Some(MAX_METADATA_LIMIT), true),
        ANONYMOUS_METADATA_LIMIT
    );
    assert_eq!(
        effective_list_limit(Some(MAX_METADATA_LIMIT), false),
        MAX_METADATA_LIMIT
    );
    assert_eq!(
        effective_list_limit(Some(usize::MAX), false),
        MAX_METADATA_LIMIT
    );
    assert_eq!(effective_list_limit(Some(0), true), 1);
}

#[test]
fn config_filters_cached() {
    // A cached candidate that realm config no longer lists must disappear
    // from fan-out immediately, without waiting for the snapshot to expire.
    let kept = iroh::SecretKey::from_bytes(&[11u8; 32]).public();
    let removed = iroh::SecretKey::from_bytes(&[12u8; 32]).public();
    let mut config = RealmConfigDocument::new(TEST_REALM_ID, Vec::new(), 2);
    config.ensure_node(kept, RealmNodeKind::Server);

    let authorized =
        authorized_realm_nodes(&config, HashSet::from([kept, removed])).expect("node ids parse");

    assert_eq!(authorized, HashSet::from([kept]));
}

#[test]
fn fanout_nodes_bounded() {
    let local = iroh::SecretKey::from_bytes(&[255u8; 32]).public();
    let mut nodes = (1u8..=64)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect::<Vec<_>>();
    nodes.push(local);
    let mut reversed = nodes.clone();
    reversed.reverse();
    let first = select_fanout_nodes(&nodes, local, b"metadata-query");
    let second = select_fanout_nodes(&reversed, local, b"metadata-query");

    assert_eq!(first, second);
    assert_eq!(first.len(), QUERY_MAX_NODES);
    assert!(first.contains(&local));
    assert_eq!(first.iter().collect::<HashSet<_>>().len(), first.len());
}

#[tokio::test]
async fn hidden_ids_match() {
    // Missing, private-denied, and policy-denied public ids must all return
    // NotFound so read-by-id cannot probe existence.
    let test = metadata_test();
    let group_id = Ulid::generate();
    let stranger = UserId::local(Ulid::generate(), TEST_REALM_ID);
    write_policy_docs(
        &test,
        group_id,
        user_role(
            UserId::local(Ulid::generate(), TEST_REALM_ID),
            HashMap::from([(
                format!("/{TEST_REALM_ID}/g/{group_id}/**"),
                Permission::WRITE,
            )]),
        ),
        vec![aruna_core::request_policy::RequestPolicy {
            policy_id: Ulid::generate(),
            name: "no-reads".to_string(),
            kind: aruna_core::request_policy::PolicyKind::Deny,
            when: None,
            expression: "permission == 'read'".to_string(),
            enabled: true,
        }],
    )
    .await;

    let public = public_record(group_id, Ulid::generate());
    seed_registry(&test, &public).await;
    let mut private = public_record(group_id, Ulid::generate());
    private.public = false;
    seed_registry(&test, &private).await;
    let missing = public_record(group_id, Ulid::generate());

    for document_id in [public.document_id, private.document_id, missing.document_id] {
        let result = drive(
            VisibleRecordOperation::new(
                TEST_REALM_ID,
                GetVisibleRequest {
                    document_id,
                    auth: Some(auth_for(stranger)),
                },
            ),
            &test.context,
        )
        .await;
        assert!(matches!(result, Err(MetadataApiError::NotFound)));
    }
}

#[tokio::test]
async fn policy_hides_record() {
    // A group deny policy removes one public record from the bulk listing
    // while leaving an allowed public record visible.
    let test = metadata_test();
    let group_id = Ulid::generate();
    let stranger = UserId::local(Ulid::generate(), TEST_REALM_ID);
    let hidden = public_record(group_id, Ulid::generate());
    let visible = public_record(group_id, Ulid::generate());
    write_policy_docs(
        &test,
        group_id,
        HashMap::new(),
        vec![aruna_core::request_policy::RequestPolicy {
            policy_id: Ulid::generate(),
            name: "hide-one".to_string(),
            kind: aruna_core::request_policy::PolicyKind::Deny,
            when: None,
            expression: format!("path.contains('{}')", hidden.document_id),
            enabled: true,
        }],
    )
    .await;
    seed_registry(&test, &hidden).await;
    seed_registry(&test, &visible).await;

    let page = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                auth: Some(auth_for(stranger)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&page), vec![visible.document_id]);
    assert_eq!(page.total_estimate, Some(1));
}

// A caller who holds no role in the group sees the public records only, and
// the counts describe the visible set rather than the scanned one.
#[tokio::test]
async fn stranger_sees_public() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let stranger = UserId::local(Ulid::generate(), TEST_REALM_ID);
    write_auth_docs(
        &test,
        group_id,
        user_role(
            UserId::local(Ulid::generate(), TEST_REALM_ID),
            HashMap::from([(
                format!("/{TEST_REALM_ID}/g/{group_id}/**"),
                Permission::WRITE,
            )]),
        ),
    )
    .await;
    let visible = public_record(group_id, Ulid::generate());
    seed_registry(&test, &visible).await;
    for _ in 0..2 {
        let mut hidden = public_record(group_id, Ulid::generate());
        hidden.public = false;
        seed_registry(&test, &hidden).await;
    }

    let page = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                auth: Some(auth_for(stranger)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&page), vec![visible.document_id]);
    assert_eq!(page.total_returned, 1);
    assert_eq!(page.total_estimate, Some(1));

    let beyond = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                after: None,
                offset: Some(1),
                auth: Some(auth_for(stranger)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert!(beyond.documents.is_empty());
    assert_eq!(beyond.total_returned, 0);
    assert_eq!(beyond.total_estimate, Some(1));
}

// An unauthenticated caller must not inherit a member's grants.
#[tokio::test]
async fn anonymous_sees_public() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let member = UserId::local(Ulid::generate(), TEST_REALM_ID);
    write_auth_docs(
        &test,
        group_id,
        user_role(
            member,
            HashMap::from([(
                format!("/{TEST_REALM_ID}/g/{group_id}/meta/**"),
                Permission::READ,
            )]),
        ),
    )
    .await;
    let visible = public_record(group_id, Ulid::generate());
    seed_registry(&test, &visible).await;
    let mut hidden = public_record(group_id, Ulid::generate());
    hidden.public = false;
    seed_registry(&test, &hidden).await;

    let anonymous = drive(
        ListVisibleOperation::new((TEST_REALM_ID, None), summary_request(group_id, false)),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&anonymous), vec![visible.document_id]);
    assert_eq!(anonymous.total_estimate, Some(1));

    let signed = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                auth: Some(auth_for(member)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(signed.total_returned, 2);
    assert_eq!(signed.total_estimate, Some(2));
}

#[tokio::test]
async fn foreign_policy_identity() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let foreign_realm = RealmId([8u8; 32]);
    let foreign_user = UserId::local(Ulid::generate(), foreign_realm);
    let record = public_record(group_id, Ulid::generate());
    write_policy_docs(
        &test,
        group_id,
        HashMap::new(),
        vec![aruna_core::request_policy::RequestPolicy {
            policy_id: Ulid::generate(),
            name: "foreign-user".to_string(),
            kind: aruna_core::request_policy::PolicyKind::Require,
            when: None,
            expression: format!("user == '{foreign_user}'"),
            enabled: true,
        }],
    )
    .await;
    seed_registry(&test, &record).await;
    let auth = AuthContext {
        user_id: foreign_user,
        realm_id: foreign_realm,
        path_restrictions: None,
        session: None,
    };

    let listed = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                auth: Some(auth.clone()),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&listed), vec![record.document_id]);

    let path = (group_id, record.document_path.as_str());
    let local = LocalPathOperation::new(TEST_REALM_ID, path, Some(auth.clone()), None);
    let candidates = drive(local, &test.context)
        .await
        .expect("path lookup succeeds");
    assert_eq!(candidates.len(), 1);
    assert!(candidates[0].record.is_some());
}

// A per-document DENY inside a group-wide grant: the estimate must decide
// each document, not reuse one representative answer for the whole group.
#[tokio::test]
async fn estimate_counts_exact() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let member = UserId::local(Ulid::generate(), TEST_REALM_ID);
    let mut allowed = public_record(group_id, Ulid::generate());
    allowed.public = false;
    let mut denied = public_record(group_id, Ulid::generate());
    denied.public = false;
    write_auth_docs(
        &test,
        group_id,
        user_role(
            member,
            HashMap::from([
                (
                    format!("/{TEST_REALM_ID}/g/{group_id}/meta/**"),
                    Permission::READ,
                ),
                (denied.permission_path.clone(), Permission::DENY),
            ]),
        ),
    )
    .await;
    seed_registry(&test, &allowed).await;
    seed_registry(&test, &denied).await;

    let page = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                auth: Some(auth_for(member)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&page), vec![allowed.document_id]);
    assert_eq!(page.total_estimate, Some(1));

    // A targeted lookup still reports no estimate for the same caller.
    let lookup = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(ESTIMATE_MIN_LIMIT - 1),
                auth: Some(auth_for(member)),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(lookup.total_returned, 1);
    assert_eq!(lookup.total_estimate, None);
}

// path_prefix must scope the estimate to the same set the page came from.
#[tokio::test]
async fn estimate_honours_prefix() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    for _ in 0..2 {
        seed_registry(&test, &public_record(group_id, Ulid::generate())).await;
    }
    let mut other = public_record(group_id, Ulid::generate());
    other.document_path = "other/excluded".to_string();
    seed_registry(&test, &other).await;

    let result = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                path_prefix: Some("datasets".to_string()),
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");

    assert_eq!(result.total_returned, 2);
    assert_eq!(result.total_estimate, Some(2));
}

// Update stamps deliberately disagree with the ascending document ids.
async fn seed_timed_records(test: &MetadataTest, group_id: GroupId) -> Vec<MetadataRegistryRecord> {
    let mut records = Vec::new();
    for updated_at_ms in [10u64, 30, 20] {
        let mut record = public_record(group_id, Ulid::generate());
        record.updated_at_ms = updated_at_ms;
        seed_registry(test, &record).await;
        records.push(record);
    }
    records
}

fn listed_ids(result: &ListVisibleResult) -> Vec<Ulid> {
    result
        .documents
        .iter()
        .map(|document| document.record.document_id)
        .collect()
}

// Recency ordering must precede the offset window so pages walk it too.
#[tokio::test]
async fn orders_recent_first() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let records = seed_timed_records(&test, group_id).await;

    let page = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                order: MetadataListOrder::Recent,
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(
        listed_ids(&page),
        vec![
            records[1].document_id,
            records[2].document_id,
            records[0].document_id
        ]
    );

    let second = drive(
        ListVisibleOperation::new(
            (TEST_REALM_ID, None),
            ListVisibleRequest {
                bearer_token: None,
                limit: Some(1),
                after: None,
                offset: Some(1),
                order: MetadataListOrder::Recent,
                ..summary_request(group_id, false)
            },
        ),
        &test.context,
    )
    .await
    .expect("listing succeeds");
    assert_eq!(listed_ids(&second), vec![records[2].document_id]);
}

// A waiting change has its place in a recent list below a prefix too. No page leaves the document
// out when the change lands between two of them.
#[tokio::test]
async fn prefix_cursor_stable() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let records = seed_timed_records(&test, group_id).await;
    let changed = MetadataRegistryRecord {
        updated_at_ms: 40,
        last_event_id: Ulid::generate(),
        ..records[0].clone()
    };
    let event = MetadataEventRecord {
        event_id: changed.last_event_id,
        occurred_at_ms: changed.updated_at_ms,
        user_id: UserId::nil(TEST_REALM_ID),
        node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
        record: changed.clone(),
        payload: MetadataEventPayload::Checkpoint { snapshot: None },
    };
    for entry in create_projection_entries(&event).expect("the event encodes") {
        write_entry(&test, entry).await;
    }

    let (mut listed, mut after) = (Vec::new(), None);
    for _ in 0..records.len() {
        let request = ListVisibleRequest {
            path_prefix: Some("datasets".to_string()),
            order: MetadataListOrder::Recent,
            limit: Some(1),
            after,
            ..summary_request(group_id, false)
        };
        let list = ListVisibleOperation::new((TEST_REALM_ID, None), request);
        let page = drive(list, &test.context).await.expect("listing succeeds");
        listed.extend(listed_ids(&page));
        after = page.next;
        seed_registry(&test, &changed).await;
    }
    let ids = |index: usize| records[index].document_id;
    assert_eq!(listed, [ids(0), ids(1), ids(2)]);
    assert_eq!(after, None);
}

// The default page stays in ascending document id order.
#[tokio::test]
async fn default_keeps_created() {
    let test = metadata_test();
    let group_id = Ulid::generate();
    let records = seed_timed_records(&test, group_id).await;

    let page = drive(
        ListVisibleOperation::new((TEST_REALM_ID, None), summary_request(group_id, false)),
        &test.context,
    )
    .await
    .expect("listing succeeds");

    let mut expected = records
        .iter()
        .map(|record| record.document_id)
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(listed_ids(&page), expected);
}

pub(super) fn auth_for(user_id: UserId) -> AuthContext {
    AuthContext {
        user_id,
        realm_id: TEST_REALM_ID,
        path_restrictions: None,
        session: None,
    }
}

pub(super) fn user_role(
    user_id: UserId,
    permissions: HashMap<String, Permission>,
) -> HashMap<RoleId, Role> {
    let role_id = Ulid::generate();
    HashMap::from([(
        role_id,
        Role {
            role_id,
            name: "listing".to_string(),
            permissions,
            assigned_users: HashSet::from([user_id]),
        },
    )])
}

// The rules collection reads both documents; without them a group yields no
// rules and every non-public record in it stays hidden.
pub(super) async fn write_auth_docs(
    test: &MetadataTest,
    group_id: GroupId,
    roles: HashMap<RoleId, Role>,
) {
    write_policy_docs(test, group_id, roles, Vec::new()).await;
}

pub(super) async fn write_policy_docs(
    test: &MetadataTest,
    group_id: GroupId,
    roles: HashMap<RoleId, Role>,
    policies: Vec<aruna_core::request_policy::RequestPolicy>,
) {
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        user_id: UserId::local(Ulid::generate(), TEST_REALM_ID),
        realm_id: TEST_REALM_ID,
    };
    let realm_doc = RealmAuthorizationDocument::default_realm_doc(TEST_REALM_ID);
    let group = Group {
        display_name: "Test".to_string(),
        group_id,
        realm_id: TEST_REALM_ID,
        owner: actor.user_id,
        roles: roles.keys().copied().collect(),
    };
    let group_doc = GroupAuthorizationDocument {
        group_id,
        roles,
        policies,
    };
    // The policy evaluator reads the group through GetGroupOperation, which needs the group
    // record as well as the auth doc, and fails closed without the realm config.
    let entries = [
        (
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            Key::from(*TEST_REALM_ID.as_bytes()),
            RealmConfigDocument::default_for_realm(TEST_REALM_ID, Vec::new())
                .to_bytes(&actor)
                .expect("realm config encodes"),
        ),
        (
            AUTH_KEYSPACE,
            Key::from(*TEST_REALM_ID.as_bytes()),
            realm_doc.to_bytes(&actor).expect("realm doc encodes"),
        ),
        (
            AUTH_KEYSPACE,
            Key::from(group_id.to_bytes()),
            group_doc.to_bytes(&actor).expect("group doc encodes"),
        ),
        (
            GROUP_KEYSPACE,
            Key::from(group_id.to_bytes()),
            group.to_bytes(&actor).expect("group encodes"),
        ),
    ];
    for (key_space, key, value) in entries {
        match test
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key,
                value: value.into(),
                txn_id: None,
            })
            .await
        {
            Event::Storage(StorageEvent::WriteResult { .. }) => {}
            other => panic!("unexpected write event: {other:?}"),
        }
    }
}

pub(super) fn summary_request(group_id: GroupId, include_summary: bool) -> ListVisibleRequest {
    ListVisibleRequest {
        bearer_token: None,
        group_id: Some(group_id),
        path_prefix: None,
        include_summary,
        limit: None,
        after: None,
        offset: None,
        order: MetadataListOrder::default(),
        auth: None,
    }
}

// The visibility cache only accepts upserts once it has been filled.
