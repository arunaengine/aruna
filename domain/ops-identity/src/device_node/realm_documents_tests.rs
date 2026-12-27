//! Tests the device copy of realm documents: no regressions, forged origins and re-basing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{RowChanges, child_changes};
use std::sync::Arc;

async fn note_membership(
    context: &Arc<DriverContext>,
    realm_id: RealmId,
    refused: bool,
    installed: bool,
) {
    let note = NoteMembershipOperation::new(realm_id, refused, installed);
    drive(note, context).await.unwrap();
}

async fn realm_removed(context: &Arc<DriverContext>, realm_id: RealmId) -> bool {
    drive(super::realm_removed(realm_id), context)
        .await
        .unwrap()
}

async fn install_documents(
    context: &Arc<DriverContext>,
    plan: &FetchPlan,
    accepted: Accepted,
    behind: u32,
) -> bool {
    let install = InstallDocumentsOperation::new(plan.clone(), accepted, behind);
    drive(install, context).await.unwrap()
}

async fn stored(context: &Arc<DriverContext>, key_space: KeySpace, key: Key) -> Option<Value> {
    let read = aruna_core::effects::StorageEffect::Read {
        key_space,
        key,
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(read).await {
        Event::Storage(aruna_core::events::StorageEvent::ReadResult { value, .. }) => value,
        _ => None,
    }
}

async fn installed_marker(context: &Arc<DriverContext>, realm_id: RealmId) -> RealmMarker {
    let key = Key::from(realm_key(realm_id));
    marker_of(stored(context, REALM_MARKER_KEYSPACE, key).await)
}

async fn read_bytes(context: &Arc<DriverContext>, target: DocumentTarget) -> Option<Vec<u8>> {
    let row = stored(context, target.storage_keyspace(), target.storage_key()).await;
    row.map(|bytes| bytes.as_ref().to_vec())
}

async fn write_batch(
    context: &Arc<DriverContext>,
    writes: Vec<(&'static str, Key, Value)>,
) -> bool {
    drive(WriteDocumentsOperation::new(writes), context)
        .await
        .is_ok()
}

async fn installed_displays(context: &Arc<DriverContext>, realm_id: RealmId) -> NodeDisplays {
    drive(super::installed_displays(realm_id), context)
        .await
        .unwrap()
}

async fn installed_group_docs(context: &Arc<DriverContext>) -> Vec<DeviceGroupDocuments> {
    drive(super::installed_group_docs(), context).await.unwrap()
}

async fn install_group_docs(
    context: &Arc<DriverContext>,
    actor: &Actor,
    group: &Group,
    authorization: &GroupAuthorizationDocument,
) -> bool {
    let install = super::install_group_docs(actor, group, authorization);
    drive(install, context).await.unwrap()
}

use aruna_core::events::MetadataAnswer;
use aruna_core::metadata::protocol::encode_message;
use aruna_core::structs::identity::realm::{RealmNodeKind, TokenRevocation};
use ulid::Ulid;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm() -> RealmId {
    RealmId::from_bytes([9u8; 32])
}

fn clock(entries: &[(u8, u64)]) -> AdminDocumentClock {
    let mut clock = AdminDocumentClock::default();
    for (seed, seq) in entries {
        clock.advance(node(*seed), *seq);
    }
    clock
}

fn config(nodes: &[u8]) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 1);
    for seed in nodes {
        config.ensure_node(node(*seed), RealmNodeKind::Server);
    }
    config
}

fn answer(nodes: &[u8], seen: &[(u8, u64)]) -> Accepted {
    let config = config(nodes);
    let documents = RealmDocuments {
        realm_config: config
            .to_bytes(&Actor {
                node_id: node(1),
                user_id: UserId::nil(realm()),
                realm_id: realm(),
            })
            .expect("config encodes"),
        realm_authorization: None,
        owner: None,
        groups: Vec::new(),
        node_infos: Vec::new(),
        management_urls: Vec::new(),
        clock: clock(seen),
        node_names: BTreeMap::new(),
        node_places: BTreeMap::new(),
    };
    accept(documents, realm()).expect("the answer is this realm's")
}

fn answer_groups(nodes: &[u8], groups: Vec<DeviceGroupDocuments>) -> Accepted {
    let mut accepted = answer(nodes, &[]);
    accepted.documents.groups = groups;
    accepted
}

// A copy that has seen less than the installed one is a rollback, whoever
// serves it: the realm's own lagging node and an evicted one look the same.
#[test]
fn refuses_older_copy() {
    let origins = realm_origins(&config(&[1, 2, 3]));
    let installed = clock(&[(1, 7), (2, 3)]);
    assert!(covers(&installed, &installed, &origins));
    assert!(covers(
        &clock(&[(1, 8), (2, 3), (3, 1)]),
        &installed,
        &origins
    ));
    assert!(!covers(&clock(&[(1, 6), (2, 3)]), &installed, &origins));
    assert!(!covers(&clock(&[(1, 7)]), &installed, &origins));
    // Nothing installed yet accepts the first answer.
    assert!(covers(
        &AdminDocumentClock::default(),
        &AdminDocumentClock::default(),
        &origins
    ));
}

// Only the realm's own nodes may appear in a marker: a peer that invents an origin,
// or one the realm has since evicted, must not lock this device out of every copy.
#[test]
fn ignores_forged_origins() {
    let realm_nodes = config(&[1, 2]);
    let origins = realm_origins(&realm_nodes);
    let inflated = clock(&[(1, 4), (7, u64::MAX)]);
    assert!(covers(&clock(&[(1, 4)]), &inflated, &origins));
    assert!(
        !trim_clock(&inflated, &origins)
            .origins
            .contains_key(&node(7).into())
    );

    // A copy is stored under the trimmed clock, so nothing forged is kept.
    let accepted = answer(&[1, 2], &[(1, 4), (7, u64::MAX)]);
    assert_eq!(accepted.clock, clock(&[(1, 4)]));

    // A node restored from a backup counts on in another series, which the marker keeps.
    let restored = clock(&[(1, 4), (1, (7 << 32) | 2)]);
    assert_eq!(trim_clock(&restored, &origins), restored);
    assert!(!covers(&clock(&[(1, 4)]), &restored, &origins));
}

// A merge between the two reads of a realm node pairs the new owner's configuration with the old
// owner's profile. The device installs neither and asks again at its next fetch.
#[test]
fn refuses_foreign_profile() {
    let [old, new] = [1, 2].map(|seed: u128| UserId::local(Ulid::from(seed), realm()));
    let mut config = config(&[2]);
    config.ensure_node(node(1), RealmNodeKind::User { owner: new });
    let profile = User {
        user_id: old,
        name: "Merged Account".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let mut documents = answer(&[2], &[]).documents;
    documents.realm_config = config.to_bytes(&owner_actor()).unwrap();
    documents.owner = Some(profile.to_bytes(&owner_actor()).unwrap());
    let message = MetadataTransportMessage::FetchedRealmDocuments {
        result: Ok(documents),
    };
    let answer = MetadataAnswer {
        peer: node(2),
        elapsed: Duration::ZERO,
        result: Ok(encode_message(&message).unwrap()),
    };
    let event = Event::Net(NetEvent::MetadataAnswer(Box::new(answer)));

    let ids = Some((node(1), realm()));
    let mut fetch = fetch_from_peers(ids, old, vec![node(2)], Duration::from_secs(1));
    fetch.first().unwrap();
    fetch.next(IoResult::Values(vec![None])).unwrap();
    let turn = fetch.next(IoResult::Event(Box::new(event)));
    assert_eq!(turn, Ok(Next::Done(false)));
}

// One refusal round proves nothing, two report removal, and a working fetch clears it.
#[tokio::test]
async fn reports_realm_removal() {
    let (_dir, context) = device(&config(&[1, 2])).await;
    assert!(membership_refused(
        "connection lost: closed by peer: realm membership (code 0)"
    ));
    assert!(membership_refused(
        "connection lost: closed by peer: realm admission (code 0)"
    ));
    assert!(!membership_refused("connection lost: closed"));

    note_membership(&context, realm(), true, false).await;
    assert!(!realm_removed(&context, realm()).await);
    note_membership(&context, realm(), false, false).await;
    note_membership(&context, realm(), true, false).await;
    assert!(realm_removed(&context, realm()).await);
    note_membership(&context, realm(), false, true).await;
    assert!(!realm_removed(&context, realm()).await);
}

// A marker can only be too high because a peer lied, so the realm agreeing
// against it is what makes it wrong - and only after it keeps saying so.
#[test]
fn rebases_after_agreement() {
    assert_eq!(rebase_after(0), (false, 1));
    assert_eq!(rebase_after(1), (false, 2));
    assert_eq!(rebase_after(2), (true, 0));
}

// One lagging node among fresh ones is not the realm disagreeing: the fresh
// copy is taken and nothing is ever re-based on the lagging one.
// An install that ended while an attempt asked its peers keeps the marker it stored.
#[test]
fn newer_marker_stays() {
    let seen = Value::from(vec![1]);
    let mark = marker_write(realm(), Some(seen), &RealmMarker::default()).unwrap();
    let changes = child_changes(mark, |_| Some(Value::from(vec![2])));
    assert_eq!(changes, RowChanges::default());
}

#[test]
fn prefers_fresh_copy() {
    let installed = clock(&[(1, 5)]);
    let mut selection = Selection::default();

    assert!(!selection.offer(answer(&[1, 2], &[(1, 3)]), &installed));
    assert!(selection.offer(answer(&[1, 2], &[(1, 6)]), &installed));
    assert_eq!(
        selection.current.expect("the fresh copy is taken").clock,
        clock(&[(1, 6)])
    );

    // Different older answers do not corroborate one another.
    let mut agreed = Selection::default();
    assert!(!agreed.offer(answer(&[1, 2], &[(1, 2)]), &installed));
    assert!(!agreed.offer(answer(&[1, 2], &[(1, 4)]), &installed));
    assert!(agreed.current.is_none());
    assert!(agreed.behind.is_none());

    // Two peers returning the same bundle may repair an inflated marker.
    assert!(!agreed.offer(answer(&[1, 2], &[(1, 4)]), &installed));
    assert_eq!(
        agreed.behind.expect("a candidate to re-base on").clock,
        clock(&[(1, 4)])
    );
}

async fn device(config: &RealmConfigDocument) -> (tempfile::TempDir, Arc<DriverContext>) {
    let dir = tempfile::tempdir().expect("temp dir");
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let bytes = config
        .to_bytes(&Actor {
            node_id: node(1),
            user_id: UserId::nil(realm()),
            realm_id: realm(),
        })
        .expect("config encodes");
    write_batch(
        &context,
        vec![(
            target.storage_keyspace(),
            target.storage_key(),
            Value::from(bytes),
        )],
    )
    .await;
    (dir, context)
}

// A copy that changed nothing still moves the marker: the device saw more
// of the realm than the marker said, and the next answer is judged by that.
#[tokio::test]
async fn advances_unchanged_marker() {
    let (_dir, context) = device(&config(&[1, 2])).await;
    let plan = FetchPlan {
        realm_id: realm(),
        node_id: node(1),
        owner: UserId::nil(realm()),
        auth: AuthContext {
            user_id: UserId::nil(realm()),
            realm_id: realm(),
            path_restrictions: None,
            session: None,
        },
        peers: Vec::new(),
        marker: RealmMarker {
            clock: clock(&[(1, 4)]),
            behind: 2,
        },
    };
    let stored = read_bytes(&context, DocumentTarget::RealmConfig { realm_id: realm() })
        .await
        .expect("the device holds a configuration");

    assert!(install_documents(&context, &plan, answer(&[1, 2], &[(1, 6)]), 0).await);

    assert_eq!(
        installed_marker(&context, realm()).await,
        RealmMarker {
            clock: clock(&[(1, 6)]),
            behind: 0
        }
    );
    assert_eq!(
        read_bytes(&context, DocumentTarget::RealmConfig { realm_id: realm() }).await,
        Some(stored),
        "the documents themselves are not rewritten"
    );
}

// A device runs no document sync, so its realm listing shows only the names and places a
// copy brought.
#[tokio::test]
async fn installs_node_names() {
    let (_dir, context) = device(&config(&[1, 2])).await;
    let plan = FetchPlan {
        realm_id: realm(),
        node_id: node(1),
        owner: UserId::nil(realm()),
        auth: AuthContext {
            user_id: UserId::nil(realm()),
            realm_id: realm(),
            path_restrictions: None,
            session: None,
        },
        peers: Vec::new(),
        marker: RealmMarker::default(),
    };
    let names = BTreeMap::from([(node(2), "Lab laptop".to_string())]);
    let place = aruna_core::structs::identity::realm::NodePlace {
        name: Some("Giessen".to_string()),
        coordinates: None,
    };
    let places = BTreeMap::from([(node(2), place)]);
    let mut named = answer(&[1, 2], &[(1, 6)]);
    named.documents.node_names = names.clone();
    named.documents.node_places = places.clone();
    assert!(install_documents(&context, &plan, named, 0).await);
    let installed = installed_displays(&context, realm()).await;
    assert_eq!((installed.names, installed.places), (names, places));

    // A later copy with the name cleared must clear it here too.
    let plan = FetchPlan {
        marker: installed_marker(&context, realm()).await,
        ..plan
    };
    assert!(install_documents(&context, &plan, answer(&[1, 2], &[(1, 7)]), 0).await);
    assert_eq!(
        installed_displays(&context, realm()).await,
        NodeDisplays::default()
    );
}

fn group_docs(seed: u128, display_name: &str) -> DeviceGroupDocuments {
    let group_id = Ulid::from(seed);
    let owner = UserId::nil(realm());
    DeviceGroupDocuments {
        group: Group {
            display_name: display_name.to_string(),
            group_id,
            realm_id: realm(),
            roles: Default::default(),
            owner,
        },
        authorization: GroupAuthorizationDocument::default_group_doc(owner, realm(), group_id),
    }
}

fn owner_actor() -> Actor {
    Actor {
        node_id: node(1),
        user_id: UserId::nil(realm()),
        realm_id: realm(),
    }
}

// A group the owner created on this device must answer at once, from the
// same two rows a realm node holds, and a repeat must not duplicate it.
#[tokio::test]
async fn installs_created_group() {
    let (_dir, context) = device(&config(&[1])).await;
    let actor = owner_actor();

    let second = group_docs(2, "second");
    assert!(install_group_docs(&context, &actor, &second.group, &second.authorization).await);
    let first = group_docs(1, "first");
    assert!(install_group_docs(&context, &actor, &first.group, &first.authorization).await);
    let renamed = group_docs(2, "renamed");
    assert!(install_group_docs(&context, &actor, &renamed.group, &renamed.authorization).await);

    assert_eq!(
        installed_group_docs(&context).await,
        vec![first, renamed],
        "one pair of rows per group, in group-id order"
    );
}

#[tokio::test]
async fn cache_stays_deleted() {
    use aruna_core::structs::identity::group_delete::{
        GroupDeletePhase, GroupDeletePlan, GroupDeleteRecord,
    };
    let (_dir, context) = device(&config(&[1])).await;
    let mut documents = group_docs(1, "Deleted");
    let owner = UserId::local(Ulid::from(3), realm());
    documents.group.owner = owner;
    documents.authorization =
        GroupAuthorizationDocument::default_group_doc(owner, realm(), documents.group.group_id);
    let actor = Actor {
        node_id: node(1),
        user_id: owner,
        realm_id: realm(),
    };
    let record = GroupDeleteRecord {
        plan: GroupDeletePlan {
            request_id: Ulid::from(2),
            group_id: documents.group.group_id,
            realm_id: realm(),
            owner,
            requested_by: owner,
            coordinator: node(1),
            nodes: BTreeSet::from([node(1)]),
        },
        phase: GroupDeletePhase::Deleted,
        deleted_by: Some(owner),
        event: None,
    };
    assert!(
        write_batch(
            &context,
            vec![(
                aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
                documents.group.group_id.to_bytes().into(),
                record.to_bytes().unwrap().into()
            )]
        )
        .await
    );
    assert!(install_group_docs(&context, &actor, &documents.group, &documents.authorization).await);
    assert!(installed_group_docs(&context).await.is_empty());
    assert!(
        read_bytes(
            &context,
            DocumentTarget::GroupAuthorization {
                group_id: documents.group.group_id
            }
        )
        .await
        .is_none()
    );
}

// An unversioned group snapshot cannot prove that an absent group was
// removed rather than still replicating to the serving node.
#[tokio::test]
async fn keeps_unlisted_groups() {
    let (_dir, context) = device(&config(&[1])).await;
    let actor = owner_actor();
    let kept = group_docs(1, "kept");
    let dropped = group_docs(2, "dropped");
    let realm_auth = DocumentTarget::RealmAuthorization { realm_id: realm() };
    assert!(
        write_batch(
            &context,
            vec![(
                realm_auth.storage_keyspace(),
                realm_auth.storage_key(),
                Value::from(vec![7u8; 8]),
            )],
        )
        .await
    );
    assert!(install_group_docs(&context, &actor, &kept.group, &kept.authorization).await);
    assert!(install_group_docs(&context, &actor, &dropped.group, &dropped.authorization).await);
    let plan = FetchPlan {
        realm_id: realm(),
        node_id: node(1),
        owner: UserId::nil(realm()),
        auth: AuthContext {
            user_id: UserId::nil(realm()),
            realm_id: realm(),
            path_restrictions: None,
            session: None,
        },
        peers: Vec::new(),
        marker: RealmMarker::default(),
    };

    assert!(install_documents(&context, &plan, answer_groups(&[1], vec![kept.clone()]), 0).await);

    assert_eq!(
        installed_group_docs(&context).await,
        vec![kept, dropped.clone()]
    );
    assert!(
        read_bytes(
            &context,
            DocumentTarget::Group {
                group_id: dropped.group.group_id
            }
        )
        .await
        .is_some()
    );
    assert_eq!(
        read_bytes(&context, realm_auth).await,
        Some(vec![7u8; 8]),
        "the realm authorization row is not a group row"
    );
}

// A fetch needs the transport that names this device: owner and peers alone never do.
#[test]
fn fetch_needs_transport() {
    let source = FetchSource::Peers {
        owner: UserId::nil(realm()),
        peers: vec![node(2)],
    };
    let mut fetch = FetchDocumentsOperation::new(None, source, Duration::from_secs(1));
    assert_eq!(fetch.first(), Ok(Next::Done(false)));
}

fn revoked(revoked: &[(&str, u64)], floor: u64) -> RealmConfigDocument {
    let mut config = config(&[1]);
    config.revocation_floor = floor;
    config.revoked_tokens = revoked
        .iter()
        .map(|(hash, expires_at)| TokenRevocation {
            token_hash: (*hash).to_string(),
            expires_at: *expires_at,
        })
        .collect();
    config
}

// A revocation this device already holds must survive a copy that lost it,
// and an expired one must not come back with it.
#[test]
fn keeps_local_revocations() {
    let now = 1_000;
    let installed = revoked(&[("live", now + 60), ("gone", now - 60)], 900);
    let mut fetched = revoked(&[("other", now + 60)], 800);

    keep_revocations(&mut fetched, &installed, now);

    let hashes: Vec<&str> = fetched
        .revoked_tokens
        .iter()
        .map(|entry| entry.token_hash.as_str())
        .collect();
    assert!(
        hashes.contains(&"live"),
        "a live revocation may not be lost"
    );
    assert!(hashes.contains(&"other"));
    assert!(!hashes.contains(&"gone"), "an expired entry stays pruned");
    assert_eq!(fetched.revocation_floor, 900);
}
