//! Call tests of the serve operation: each request runs its child and answers its reply.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::api::MetadataApiError;
use crate::tests::calls::{actor, caller_of, child, node, runs_child};
use aruna_core::bucket_read::GetBucketError;
use aruna_core::metadata::api::{ExportMetadataResult, MetadataRawView};
use aruna_core::metadata::protocol::{encode_message, shard_answer};
use aruna_core::metadata::{
    MaterializationState, MetadataError, MetadataQueryResults, MetadataRawRevision,
};
use aruna_core::placement::cover::metadata_shards;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::placement::record::{METADATA_HANDLE, PlacementRef};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::place::PlaceFound;
use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use aruna_ops_identity::document_repository::GetConfigError;

fn local() -> ServeNode {
    ServeNode {
        local: Some((node(1), RealmId([1u8; 32]))),
        graph: true,
        indexed: false,
        metadata_bytes: 1024,
        here: None,
        routing: None,
    }
}

fn no_realm() -> ServeNode {
    ServeNode {
        local: None,
        ..local()
    }
}

fn reply(turn: ServeTurn) -> MetadataTransportMessage {
    match turn {
        Ok(Next::Done((reply, None))) => reply,
        other => panic!("expected a reply, got {other:?}"),
    }
}

#[test]
fn realm_ask_unavailable() {
    // A node without a realm answers a realm request without asking anything.
    let request = MetadataTransportMessage::PromotionCheck;
    let mut serve = ServeRequestOperation::new(node(2), no_realm(), request);
    assert_eq!(
        reply(serve.first()),
        MetadataTransportMessage::PromotionReady {
            result: Err(MetadataReadError::Unavailable)
        }
    );
}

#[test]
fn promotion_check_answered() {
    let mut serve =
        ServeRequestOperation::new(node(2), local(), MetadataTransportMessage::PromotionCheck);
    assert!(runs_child(serve.first()));
    let answer: Result<PromotionAnswer, MetadataReadError> = Ok(Ok(true));
    assert_eq!(
        reply(serve.next(child(answer))),
        MetadataTransportMessage::PromotionReady { result: Ok(true) }
    );
}

#[test]
fn staging_spec_refused() {
    let request = MetadataTransportMessage::StagingSpec {
        transfer_id: ulid::Ulid::from_bytes([3u8; 16]),
        job_id: aruna_core::structs::execution::job::identity::JobId::from_bytes([4u8; 16]),
    };
    let mut serve = ServeRequestOperation::new(node(2), local(), request);
    assert!(runs_child(serve.first()));
    let answer: Result<HandedImport, MetadataReadError> = Err(MetadataReadError::NotFound);
    assert_eq!(
        reply(serve.next(child(answer))),
        MetadataTransportMessage::StagingSpecResult {
            result: Err(MetadataReadError::NotFound)
        }
    );
}

#[test]
fn other_request_rejected() {
    let request = MetadataTransportMessage::SyncMirrorCreated;
    let mut serve = ServeRequestOperation::new(node(2), local(), request.clone());
    let unexpected = MetadataTransportMessage::Reject("unexpected metadata control message".into());
    assert_eq!(reply(serve.first()), unexpected);
}

fn owner_read(realm: bool) -> CallerReadOperation {
    let request = MetadataTransportMessage::BucketOwner {
        auth_token: None,
        bucket: "b".to_string(),
    };
    let serving = if realm { local() } else { no_realm() };
    CallerReadOperation::new(node(2), serving, request, ReadReply::Owner)
}

#[test]
fn graph_needs_store() {
    // Without the graph store a graph read answers before the caller is checked.
    let request = MetadataTransportMessage::QueryGraphs {
        auth_token: None,
        graph_iris: None,
        sparql: "ASK {}".to_string(),
    };
    let serving = ServeNode {
        graph: false,
        ..local()
    };
    let mut read = CallerReadOperation::new(node(2), serving, request, ReadReply::Query);
    assert_eq!(
        read.first(),
        Ok(Next::Done(MetadataTransportMessage::QueryResults {
            result: Err(MetadataReadError::Unavailable)
        }))
    );
}

#[test]
fn read_needs_realm() {
    let mut read = owner_read(false);
    assert_eq!(
        read.first(),
        Ok(Next::Done(MetadataTransportMessage::BucketOwnerResult {
            result: Err(MetadataReadError::Unavailable)
        }))
    );
}

#[test]
fn refused_caller_answered() {
    let mut read = owner_read(true);
    assert!(runs_child(read.first()));
    let refused: Result<Option<AuthContext>, MetadataReadError> = Err(MetadataReadError::Forbidden);
    assert_eq!(
        read.next(child(refused)),
        Ok(Next::Done(MetadataTransportMessage::BucketOwnerResult {
            result: Err(MetadataReadError::Forbidden)
        }))
    );
}

#[test]
fn owner_needs_caller() {
    let mut read = owner_read(true);
    read.first().unwrap();
    let anonymous: Result<Option<AuthContext>, MetadataReadError> = Ok(None);
    assert_eq!(
        read.next(child(anonymous)),
        Ok(Next::Done(MetadataTransportMessage::BucketOwnerResult {
            result: Err(MetadataReadError::Unauthorized)
        }))
    );
}

#[test]
fn owner_missing_bucket() {
    let mut read = owner_read(true);
    read.first().unwrap();
    let caller: Result<Option<AuthContext>, MetadataReadError> =
        Ok(Some(caller_of(RealmId([1u8; 32]))));
    assert!(runs_child(read.next(child(caller))));
    let missing: Result<aruna_core::structs::storage::blob::BucketInfo, GetBucketError> =
        Err(GetBucketError::NotFound);
    assert_eq!(
        read.next(child(missing)),
        Ok(Next::Done(MetadataTransportMessage::BucketOwnerResult {
            result: Err(MetadataReadError::NotFound)
        }))
    );
}

fn config(seed: u8) -> Result<RealmConfigDocument, GetConfigError> {
    Ok(RealmConfigDocument::new(RealmId([seed; 32]), Vec::new(), 2))
}

fn digest(seed: u8) -> [u8; 32] {
    config(seed).unwrap().digest().unwrap()
}

#[test]
fn export_needs_digest() {
    // A Profile export under another realm config than the sender's answers unavailable.
    let ask = ExportAsk::Profile {
        profile_id: ulid::Ulid::from_bytes([5u8; 16]),
        expected_revision: ulid::Ulid::from_bytes([6u8; 16]),
        metadata_bytes: 1024,
    };
    let mut export = ExportServeOperation::new((node(2), local()), digest(1), ask);
    assert!(runs_child(export.first()));
    assert_eq!(
        export.next(child(config(2))),
        Ok(Next::Done((
            MetadataTransportMessage::ForwardedExport {
                result: Err(MetadataReadError::Unavailable)
            },
            None
        )))
    );
}

fn profile_export(jsonld: &str) -> ExportMetadataResult {
    let (profile, revision) = (profile_id(), ulid::Ulid::from_parts(9, 9));
    let record = MetadataRegistryRecord {
        realm_id: RealmId([1u8; 32]),
        group_id: ulid::Ulid::from_parts(2, 2),
        document_id: profile,
        document_path: "profiles/example".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(profile),
        public: true,
        permission_path: String::new(),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: revision,
        last_event_id: revision,
    };
    let raw = MetadataRawView {
        revision: MetadataRawRevision {
            jsonld: jsonld.to_string(),
            winning_event_id: revision,
            context_digest: [1; 32],
            dataset_digest: None,
            merged: None,
        },
        projection_state: MaterializationState::Materialized,
        projected_event_id: Some(revision),
    };
    ExportMetadataResult::Raw {
        record,
        raw,
        dataset_digest: None,
    }
}

fn profile_id() -> ulid::Ulid {
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let id = MetaResourceId::from_parts(1, handle, BucketId::new(1).unwrap(), 1).unwrap();
    id.as_ulid()
}

#[test]
fn profile_export_bounded() {
    // The holder serves a Profile within the asker's bound when it is below its own limit, and
    // refuses a larger one as it refuses a document export.
    let mut holders = RealmConfigDocument::default_for_realm(RealmId([1u8; 32]), Vec::new());
    holders.seed_default_placement();
    for seed in [1, 2] {
        holders.ensure_node(node(seed), RealmNodeKind::Server);
    }
    let serve = |jsonld: &str| {
        let ask = ExportAsk::Profile {
            profile_id: profile_id(),
            expected_revision: ulid::Ulid::from_parts(9, 9),
            metadata_bytes: 8,
        };
        let digest = holders.digest().unwrap();
        let mut export = ExportServeOperation::new((node(2), local()), digest, ask);
        assert!(runs_child(export.first()));
        let config: Result<RealmConfigDocument, GetConfigError> = Ok(holders.clone());
        assert!(runs_child(export.next(child(config))));
        let served: Result<ExportMetadataResult, MetadataReadError> = Ok(profile_export(jsonld));
        export.next(child(served))
    };

    let within = profile_export("{}");
    let body = postcard::to_allocvec(&within).unwrap();
    assert_eq!(
        serve("{}"),
        Ok(Next::Done((
            MetadataTransportMessage::ForwardedExport {
                result: Ok(body.len() as u64)
            },
            Some(body)
        )))
    );
    assert_eq!(
        serve("{\"@graph\": []}"),
        Ok(Next::Done((
            MetadataTransportMessage::ForwardedExport {
                result: Err(MetadataReadError::TooLarge)
            },
            None
        )))
    );
}

#[test]
fn query_needs_holder() {
    // A document query for a document this node does not hold is never checked further.
    let ask = PathAsk::Query {
        document_id: ulid::Ulid::from_bytes([5u8; 16]),
        sparql: "ASK {}".to_string(),
        digest: digest(1),
    };
    let mut query = PathReadOperation::new((node(2), local()), None, ask);
    assert!(runs_child(query.first()));
    assert_eq!(
        query.next(child(config(1))),
        Ok(Next::Done(MetadataTransportMessage::DocumentQueryResults {
            result: Err(MetadataReadError::Unavailable)
        }))
    );
}

/// A realm of six nodes, of which this one holds only some of the shards.
fn six_nodes() -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(RealmId([1u8; 32]), Vec::new());
    config.seed_default_placement();
    for seed in 1..=6 {
        config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    config
}

fn shard_read(peer: u8, request: &MetadataTransportMessage) -> ShardReadOperation {
    let shards = metadata_shards(&six_nodes(), None);
    let request = encode_message(request).unwrap();
    ShardReadOperation::new(node(peer), local(), shards, request)
}

fn rejected(turn: Result<Next<MetadataTransportMessage>, IoError>) -> bool {
    matches!(turn, Ok(Next::Done(MetadataTransportMessage::Reject(_))))
}

// A node answers for the shards it holds and names every other one, so the sender asks on.
#[test]
fn names_unheld_shards() {
    let config = six_nodes();
    let asked = metadata_shards(&config, None);
    let path = MetadataTransportMessage::ForwardPathLookup {
        auth_token: None,
        group_id: ulid::Ulid::from_bytes([5u8; 16]),
        document_path: "a/b".to_string(),
    };
    let mut read = shard_read(2, &path);
    assert!(runs_child(read.first()));
    assert!(runs_child(
        read.next(child(Ok::<_, GetConfigError>(config.clone())))
    ));
    let found = MetadataTransportMessage::ForwardedPathLookup {
        result: Ok(Vec::new()),
    };
    let answer = read.next(child(Ok::<_, IoError>(found.clone())));
    let Ok(Next::Done(reply)) = answer else {
        panic!("expected the answer, got {answer:?}");
    };
    let (answer, refused) = shard_answer(reply).unwrap();
    assert_eq!(answer, found);
    let (served, unheld) = asked.split_served(&config, node(1));
    assert!(!served.is_empty() && !unheld.is_empty());
    assert_eq!(refused, unheld);
}

// Only reads that go by shard are run, and only for a node of this realm.
#[test]
fn refuses_other_reads() {
    let config = || child(Ok::<_, GetConfigError>(six_nodes()));
    let nested = MetadataTransportMessage::ReadShards {
        shards: Default::default(),
        request: Vec::new(),
    };
    for request in [MetadataTransportMessage::PromotionCheck, nested] {
        let mut read = shard_read(2, &request);
        read.first().unwrap();
        assert!(rejected(read.next(config())));
    }
    let count = MetadataTransportMessage::CountDocuments { group_id: None };
    let mut stranger = shard_read(9, &count);
    stranger.first().unwrap();
    assert!(rejected(stranger.next(config())));
}

fn relationship(source_bucket: &str) -> aruna_core::structs::sync_relationship::SyncRelationship {
    use aruna_core::structs::storage::replication::ArunaArn;
    use aruna_core::structs::sync_relationship::{SyncMode, SyncState, SyncStatusSnapshot};
    let realm_id = RealmId([1u8; 32]);
    aruna_core::structs::sync_relationship::SyncRelationship {
        id: ulid::Ulid::from_bytes([7u8; 16]),
        source: ArunaArn::s3_bucket(realm_id, node(1), source_bucket).unwrap(),
        target: ArunaArn::s3_bucket(realm_id, node(2), "target").unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: aruna_core::user::id::UserId::local(
            ulid::Ulid::from_bytes([8u8; 16]),
            realm_id,
        ),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    }
}

#[test]
fn workspace_delete_allowed() {
    // Only a delete may name a workspace bucket, and only its creator may ask.
    use super::mirror::valid_sync_request;
    let stored = relationship("ws-temporary");
    let buckets = ("ws-temporary", "target");
    let realm_id = RealmId([1u8; 32]);
    assert!(valid_sync_request(
        &stored,
        buckets,
        realm_id,
        stored.created_by,
        true
    ));
    assert!(!valid_sync_request(
        &stored,
        buckets,
        realm_id,
        stored.created_by,
        false
    ));
    let other = aruna_core::user::id::UserId::local(ulid::Ulid::from_bytes([9u8; 16]), realm_id);
    assert!(!valid_sync_request(&stored, buckets, realm_id, other, true));
}

#[test]
fn rollback_check_scope() {
    use super::mirror::RollbackRequest;
    let stored = relationship("source");
    let request = RollbackRequest {
        peer: node(1),
        local_node: node(2),
        vouched: true,
    };
    assert!(request.allows(&stored, &stored));
    let other_peer = RollbackRequest {
        peer: node(3),
        ..request
    };
    assert!(!other_peer.allows(&stored, &stored));
    let outgoing = RollbackRequest {
        peer: node(2),
        local_node: node(1),
        ..request
    };
    assert!(!outgoing.allows(&stored, &stored));
    let bearer = RollbackRequest {
        vouched: false,
        ..request
    };
    assert!(!bearer.allows(&stored, &stored));
    let mut changed = stored.clone();
    changed.created_at += std::time::Duration::from_millis(1);
    assert!(!request.allows(&stored, &changed));
}

#[test]
fn sync_bucket_owned() {
    // A mirror's new bucket belongs to the source group and the mirror's creator.
    let stored = relationship("source");
    let group = ulid::Ulid::from_bytes([4u8; 16]);
    let bucket = super::mirror::sync_bucket(group, &stored);
    assert_eq!(bucket.group_id, group);
    assert_eq!(bucket.created_by, stored.created_by);
}

#[test]
fn mirror_needs_token() {
    use super::mirror::{MirrorRequest, MirrorServeOperation};
    let request = MirrorRequest {
        token: None,
        relationship: relationship("source"),
        source_group: None,
        extras: None,
        delete: true,
        rollback: false,
    };
    let mut mirror = MirrorServeOperation::new(node(1), local().local, request);
    let denied = MetadataTransportMessage::Reject("access_denied".to_string());
    assert_eq!(mirror.first(), Ok(Next::Done(denied)));
}

#[test]
fn read_only_refused() {
    // A read-only bucket refuses a mirror like a denied write, before any bucket is made.
    use super::mirror::{MirrorRequest, MirrorServeOperation};
    use crate::s3::bucket::write_guard::BucketGuardError;
    let realm_id = RealmId([1u8; 32]);
    let caller = caller_of(realm_id);
    let mut stored = relationship("source");
    stored.created_by = caller.user_id;
    let request = MirrorRequest {
        token: Some(aruna_core::metadata::AuthToken::Internal(caller.clone())),
        relationship: stored,
        source_group: Some(ulid::Ulid::from_bytes([4u8; 16])),
        extras: None,
        delete: false,
        rollback: false,
    };
    let mut mirror = MirrorServeOperation::new(node(1), Some((node(2), realm_id)), request);
    assert!(runs_child(mirror.first()));
    let accepted: Result<AuthContext, aruna_core::events::PeerAuthRefusal> = Ok(caller);
    assert!(runs_child(mirror.next(child(accepted))));
    let guarded: Result<(), BucketGuardError> = Err(BucketGuardError::ReadOnly("target".into()));
    let denied = MetadataTransportMessage::Reject("access_denied".to_string());
    assert_eq!(mirror.next(child(guarded)), Ok(Next::Done(denied)));
}

#[test]
fn bound_target_refused() {
    // A bucket stored on several nodes takes no sync, which only a caller with WRITE learns.
    use super::mirror::{MirrorRequest, MirrorServeOperation};
    use crate::distribution::test_record::{binding, record};
    use crate::s3::bucket::write_guard::BucketGuardError;
    use aruna_ops_identity::auth::error::AuthorizeError;
    let realm_id = RealmId([1u8; 32]);
    let caller = caller_of(realm_id);
    let mut stored = relationship("source");
    stored.created_by = caller.user_id;
    let mut bucket = super::mirror::sync_bucket(ulid::Ulid::from_bytes([4u8; 16]), &stored);
    bucket.distribution = Some(binding(&record(true).0, 1, 5));
    for (allowed, reason) in [
        (Ok(()), "distributed_bucket"),
        (Err(AuthorizeError::PermissionDenied), "access_denied"),
    ] {
        let request = MirrorRequest {
            token: Some(aruna_core::metadata::AuthToken::Internal(caller.clone())),
            relationship: stored.clone(),
            source_group: Some(ulid::Ulid::from_bytes([4u8; 16])),
            extras: Some(aruna_core::request_policy::PolicyRequestExtras::rest()),
            delete: false,
            rollback: false,
        };
        let mut mirror = MirrorServeOperation::new(node(1), Some((node(2), realm_id)), request);
        assert!(runs_child(mirror.first()));
        let accepted: Result<AuthContext, aruna_core::events::PeerAuthRefusal> = Ok(caller.clone());
        assert!(runs_child(mirror.next(child(accepted))));
        let guarded: Result<(), BucketGuardError> = Ok(());
        assert!(runs_child(mirror.next(child(guarded))));
        let found: Result<_, GetBucketError> = Ok(bucket.clone());
        assert!(runs_child(mirror.next(child(found))));
        let refused = MetadataTransportMessage::Reject(reason.to_string());
        assert_eq!(mirror.next(child(allowed)), Ok(Next::Done(refused)));
    }
}

#[test]
fn refused_forward_prefixed() {
    use super::forwards::ForwardReply;
    let error = IoError::Unexpected {
        expected: "a reply",
        got: "none",
    };
    let failed: Result<MetadataTransportMessage, IoError> = Err(error.clone());
    let reply = ForwardReply::Refused("group create failed: ").answer(child(failed));
    let expected = format!("group create failed: {error}");
    assert_eq!(reply, Ok(MetadataTransportMessage::Reject(expected)));
}

#[test]
fn late_audit_unavailable() {
    // An audit page the deadline cut off answers unavailable.
    use super::forwards::ForwardReply;
    use aruna_core::events::{GroupEvent, GroupResult};
    let results = vec![GroupResult::Unfinished];
    let late = IoResult::Group(GroupEvent::Finished { results });
    assert_eq!(
        ForwardReply::Audit.answer(late),
        Ok(MetadataTransportMessage::ForwardedAuditPage {
            result: Err(MetadataReadError::Unavailable)
        })
    );
}

#[test]
fn audit_needs_caller() {
    use super::forwards::PeerAuditOperation;
    let request = aruna_core::audit::AuditPageRequest {
        auth_token: None,
        config_digest: [0u8; 32],
        realm_id: RealmId([1u8; 32]),
        group_id: ulid::Ulid::from_bytes([2u8; 16]),
        document_id: None,
        start_after: None,
        limit: 10,
    };
    let mut audit = PeerAuditOperation::new(node(2), (node(1), RealmId([1u8; 32])), request);
    assert!(runs_child(audit.first()));
    let anonymous: Result<Option<AuthContext>, MetadataReadError> = Ok(None);
    assert_eq!(
        audit.next(child(anonymous)),
        Err(MetadataReadError::Unauthorized)
    );
}

#[test]
fn held_needs_holder() {
    // A record read for a document this node does not hold answers unavailable.
    use super::held::{HeldAsk, HeldReadOperation};
    let document_id = ulid::Ulid::from_bytes([5u8; 16]);
    let read = (None, digest(1));
    let mut held = HeldReadOperation::new((node(2), local()), read, document_id, HeldAsk::Record);
    assert!(runs_child(held.first()));
    assert!(runs_child(held.next(child(config(1)))));
    let caller: Result<Option<AuthContext>, MetadataReadError> = Ok(None);
    assert_eq!(
        held.next(child(caller)),
        Ok(Next::Done(MetadataTransportMessage::ForwardedRead {
            result: Err(MetadataReadError::Unavailable)
        }))
    );
}

#[test]
fn write_needs_digest() {
    use super::writes::WriteServeOperation;
    let request = MetadataTransportMessage::ForwardDeleteDocument {
        auth_token: None,
        config_digest: digest(1),
        document_id: ulid::Ulid::from_bytes([5u8; 16]),
    };
    let mut write = WriteServeOperation::new((node(2), local()), digest(1), request);
    assert!(runs_child(write.first()));
    assert_eq!(
        write.next(child(config(2))),
        Ok(Next::Done(
            MetadataTransportMessage::ForwardedWriteUnavailable
        ))
    );
}

#[test]
fn create_needs_path() {
    // A create whose path is only slashes is refused before any write check.
    use super::writes::WriteServeOperation;
    use aruna_core::metadata::api::CreateDocumentPayload;
    use aruna_ops_identity::forward::authorize::ForwardAuthError;
    let request = MetadataTransportMessage::ForwardCreateDocument {
        auth_token: None,
        config_digest: digest(1),
        group_id: ulid::Ulid::from_bytes([3u8; 16]),
        document_id: ulid::Ulid::from_bytes([5u8; 16]),
        document_path: "/".to_string(),
        public: false,
        payload: CreateDocumentPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
        commit_message: None,
    };
    let mut write = WriteServeOperation::new((node(2), local()), digest(1), request);
    write.first().unwrap();
    assert!(runs_child(write.next(child(config(1)))));
    let caller: Result<AuthContext, ForwardAuthError> = Ok(caller_of(RealmId([1u8; 32])));
    let refused = "forwarded metadata create has an empty document path".to_string();
    assert_eq!(
        write.next(child(caller)),
        Ok(Next::Done(MetadataTransportMessage::Reject(refused)))
    );
}

/// The store's answer to a query it refuses for good.
fn over_limit() -> IoResult {
    let limit = MetadataError::InvalidInput("result rows exceeds limit 10000".to_string());
    child(Err::<MetadataQueryResults, _>(limit))
}

#[test]
fn refused_query_told() {
    // The asking node must tell a refused query from an outage of this node.
    let request = MetadataTransportMessage::QueryGraphs {
        auth_token: None,
        graph_iris: None,
        sparql: "ASK {}".to_string(),
    };
    let mut read = CallerReadOperation::new(node(2), local(), request, ReadReply::Query);
    read.first().unwrap();
    let anonymous: Result<Option<AuthContext>, MetadataReadError> = Ok(None);
    assert!(runs_child(read.next(child(anonymous))));
    let Ok(Next::Done(MetadataTransportMessage::QueryResults { result })) = read.next(over_limit())
    else {
        panic!("expected the query answer");
    };
    assert_eq!(result, Err(MetadataReadError::Refused));
}

/// A realm config under which every node of `seeds` may hold metadata.
fn holding(seeds: &[u8]) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(RealmId([1u8; 32]), Vec::new());
    config.seed_default_placement();
    for seed in seeds {
        config.ensure_node(node(*seed), RealmNodeKind::Server);
    }
    config
}

fn held_record() -> MetadataRegistryRecord {
    let ExportMetadataResult::Raw { record, .. } = profile_export("{}") else {
        panic!("expected a raw export");
    };
    record
}

#[test]
fn refused_document_told() {
    let holders = holding(&[1, 2]);
    let ask = PathAsk::Query {
        document_id: profile_id(),
        sparql: "ASK {}".to_string(),
        digest: holders.digest().unwrap(),
    };
    let mut query = PathReadOperation::new((node(2), local()), None, ask);
    query.first().unwrap();
    assert!(runs_child(
        query.next(child(Ok::<_, GetConfigError>(holders)))
    ));
    let anonymous: Result<Option<AuthContext>, MetadataReadError> = Ok(None);
    assert!(runs_child(query.next(child(anonymous))));
    let record: Result<MetadataRegistryRecord, MetadataApiError> = Ok(held_record());
    assert!(runs_child(query.next(child(record))));
    let answer = query.next(over_limit());
    let Ok(Next::Done(MetadataTransportMessage::DocumentQueryResults { result })) = answer else {
        panic!("expected the query answer");
    };
    assert_eq!(result, Err(MetadataReadError::Refused));
}

/// Runs a forwarded write up to its last answer, `outcome`, and returns the reply.
fn served_write(
    request: MetadataTransportMessage,
    checks: Vec<IoResult>,
    outcome: IoResult,
) -> MetadataTransportMessage {
    served_by(local(), request, checks, outcome)
}

fn served_by(
    local: ServeNode,
    request: MetadataTransportMessage,
    checks: Vec<IoResult>,
    outcome: IoResult,
) -> MetadataTransportMessage {
    use super::writes::WriteServeOperation;
    use aruna_ops_identity::forward::authorize::ForwardAuthError;
    let holders = holding(&[1, 3]);
    let digest = holders.digest().unwrap();
    let mut write = WriteServeOperation::new((node(3), local), digest, request);
    write.first().unwrap();
    let caller: Result<AuthContext, ForwardAuthError> = Ok(caller_of(RealmId([1u8; 32])));
    let start = [child(Ok::<_, GetConfigError>(holders)), child(caller)];
    for answer in start.into_iter().chain(checks) {
        assert!(runs_child(write.next(answer)));
    }
    let Ok(Next::Done(reply)) = write.next(outcome) else {
        panic!("expected the write's reply");
    };
    reply
}

/// The caller of a write at a node that does not hold the document.
fn origin() -> Actor {
    Actor {
        realm_id: RealmId([1u8; 32]),
        ..actor(node(3))
    }
}

fn unpublished() -> MetadataError {
    MetadataError::Validation(vec![aruna_core::metadata::MetadataValidationViolation {
        code: "missing_date_published".to_string(),
        message: "the root has no datePublished".to_string(),
        pointer: "/@graph/1".to_string(),
        entity_id: Some("./".to_string()),
    }])
}

// Each holder deletes itself, and each checks the caller's rights on its own record first, also one
// that is not the first holder.
#[test]
fn delete_rights_checked() {
    use crate::metadata::delete_document::DeleteDocumentError;
    use crate::metadata::forward::replay::HeldRecordError;
    use crate::metadata::persistent_id::forward::pid_authority_node;
    use aruna_core::metadata::protocol::WriteAuthError;
    use aruna_ops_identity::auth::error::AuthorizeError;
    let first = pid_authority_node(&holding(&[1, 3]), RealmId([1u8; 32]), profile_id());
    assert_eq!(first, Some(node(1)));
    let second = || ServeNode {
        local: Some((node(3), RealmId([1u8; 32]))),
        ..local()
    };
    let request = || MetadataTransportMessage::ForwardDeleteDocument {
        auth_token: None,
        config_digest: digest(1),
        document_id: profile_id(),
    };
    let held = || child(Ok::<_, HeldRecordError>(held_record()));
    let denied = child(Err::<(), _>(AuthorizeError::PermissionDenied));
    let refused = served_by(second(), request(), vec![held()], denied);
    assert!(
        matches!(
            refused,
            MetadataTransportMessage::ForwardedWriteDenied {
                error: WriteAuthError::Forbidden
            }
        ),
        "{refused:?}"
    );
    let allowed = vec![held(), child(Ok::<(), AuthorizeError>(()))];
    let fenced = child(Err::<(), _>(DeleteDocumentError::PlacementFenced));
    let reply = served_by(second(), request(), allowed, fenced);
    assert!(
        matches!(&reply, MetadataTransportMessage::Reject(reason) if reason.contains("delete")),
        "{reply:?}"
    );
}

// A finished batch in a forwarded update is refused before the document is read.
#[test]
fn forwarded_batch_refused() {
    use super::writes::WriteServeOperation;
    use aruna_core::metadata::api::UpdateDocumentMutation;
    use aruna_core::metadata::{MetadataBatch, MetadataBatchSource};
    use aruna_ops_identity::forward::authorize::ForwardAuthError;

    let batch = MetadataBatch {
        graph_iri: held_record().graph_iri,
        actor: [7; 32],
        counter: 1,
        base_clock: craqle::VectorClock::default(),
        ops: Vec::new(),
        timestamp_millis: 1,
    };
    let authored = MetadataBatchSource::UpsertDataEntity {
        jsonld: "{}".to_string(),
    };
    for mutation in [
        UpdateDocumentMutation::ApplyBatch {
            batch: Box::new(batch),
            authored,
        },
        UpdateDocumentMutation::Checkpoint,
    ] {
        let request = MetadataTransportMessage::ForwardUpdateDocument {
            auth_token: None,
            config_digest: digest(1),
            document_id: profile_id(),
            public: None,
            mutation,
            expected_revision: None,
            commit_message: None,
        };
        let holders = holding(&[1, 3]);
        let holders_digest = holders.digest().unwrap();
        let mut write = WriteServeOperation::new((node(3), local()), holders_digest, request);
        write.first().unwrap();
        write.next(child(Ok::<_, GetConfigError>(holders))).unwrap();
        let caller = Ok::<_, ForwardAuthError>(caller_of(RealmId([1u8; 32])));
        let reply = write.next(child(caller));
        assert!(
            matches!(&reply, Ok(Next::Done(MetadataTransportMessage::Reject(_)))),
            "{reply:?}"
        );
    }
}

#[test]
fn faulty_update_listed() {
    // The faults this holder finds in a crate reach the caller of the node that forwarded it.
    use crate::metadata::forward::replay::HeldRecordError;
    use crate::metadata::forward::routed::update::{DocumentUpdate, RouteUpdateOperation};
    use crate::metadata::forward::write::MetadataWriteError;
    use crate::metadata::update_document::UpdateDocumentError;
    use aruna_core::metadata::api::UpdateDocumentMutation;
    use aruna_ops_identity::auth::error::AuthorizeError;
    use aruna_ops_identity::forward::routing::HolderWriteError;
    let mutation = UpdateDocumentMutation::ReplaceRoCrate {
        jsonld: "{}".to_string(),
    };
    let faulty = || UpdateDocumentError::MetadataError(unpublished());
    let reply = served_write(
        MetadataTransportMessage::ForwardUpdateDocument {
            auth_token: None,
            config_digest: digest(1),
            document_id: profile_id(),
            public: None,
            mutation: mutation.clone(),
            expected_revision: None,
            commit_message: None,
        },
        vec![
            child(Ok::<_, HeldRecordError>(held_record())),
            child(Ok::<(), AuthorizeError>(())),
        ],
        child(Err::<MetadataRegistryRecord, _>(faulty())),
    );
    let update = DocumentUpdate {
        public: None,
        mutation,
        expected_revision: None,
        commit_message: None,
    };
    let document = (None, profile_id());
    let mut route = RouteUpdateOperation::new((origin(), Some(node(3))), document, update, None);
    route.first().unwrap();
    let config = child(Ok::<_, GetConfigError>(holding(&[1, 3])));
    assert!(matches!(
        route.next(config),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let answered = route.next(child(Ok::<_, HolderWriteError>(reply)));
    assert_eq!(answered, Err(MetadataWriteError::from(faulty())));
}

#[test]
fn faulty_create_listed() {
    use crate::metadata::create_document::{
        CreateDocumentConfig, CreateDocumentError, CreateDocumentOperation, CreateDocumentResult,
    };
    use crate::metadata::forward::authorized_create::ForwardCreateOperation;
    use crate::metadata::forward::replay::CreateRows;
    use crate::metadata::forward::route_create::RouteCreateOperation;
    use crate::metadata::forward::write::MetadataWriteError;
    use aruna_core::metadata::api::CreateDocumentPayload;
    use aruna_ops_identity::auth::error::AuthorizeError;
    use aruna_ops_identity::forward::routing::HolderWriteError;
    let config = CreateDocumentConfig {
        actor: origin(),
        group_id: ulid::Ulid::from_parts(2, 2),
        document_id: profile_id(),
        document_path: "profiles/example".to_string(),
        public: false,
        payload: CreateDocumentPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
    };
    let faulty = || CreateDocumentError::MetadataError(unpublished());
    let reply = served_write(
        MetadataTransportMessage::ForwardCreateDocument {
            auth_token: None,
            config_digest: digest(1),
            group_id: config.group_id,
            document_id: config.document_id,
            document_path: config.document_path.clone(),
            public: config.public,
            payload: config.payload.clone(),
            commit_message: None,
        },
        vec![
            child(Ok::<(), AuthorizeError>(())),
            child(Ok::<Option<CreateRows>, IoError>(None)),
        ],
        child(Err::<CreateDocumentResult, _>(faulty())),
    );

    let origin = (Some(node(3)), holding(&[1, 3]));
    let mut forward =
        ForwardCreateOperation::new(origin, (config.clone(), Some(node(1))), (None, None));
    forward.first().unwrap();
    let forwarded = forward.next(child(Ok::<_, HolderWriteError>(reply.clone())));

    let create = CreateDocumentOperation::new(config);
    let mut route = RouteCreateOperation::new(create, Some(node(3)), None);
    route.first().unwrap();
    let elsewhere = Err::<CreateDocumentResult, _>(CreateDocumentError::HoldsNoBucket);
    assert!(runs_child(route.next(child(elsewhere))));
    let config = child(Ok::<_, GetConfigError>(holding(&[1, 3])));
    assert!(matches!(
        route.next(config),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let routed = route.next(crate::tests::peers::peer_answer(node(1), &reply));

    let listed = || Err(MetadataWriteError::from(faulty()));
    assert_eq!([forwarded, routed], [listed(), listed()]);
}

#[test]
fn create_asks_group() {
    // The computer of a person creates only what the interfaces of a server would let that person
    // create, with a right on the group's metadata. A server node vouches for its own jobs.
    use super::writes::WriteServeOperation;
    use aruna_core::metadata::api::CreateDocumentPayload;
    use aruna_core::request_policy::PolicyRequestExtras;
    use aruna_ops_identity::forward::authorize::{
        AuthorizeCreateOperation, CreateScope, ForwardAuthError,
    };
    let realm_id = RealmId([1u8; 32]);
    let caller = caller_of(realm_id);
    let (group_id, id) = (ulid::Ulid::from_parts(2, 2), ulid::Ulid::from_parts(3, 3));
    let device = RealmNodeKind::User {
        owner: caller.user_id,
    };
    let bearer = || AuthToken::bearer("token").unwrap();
    let internal = || AuthToken::internal(caller.clone());
    for (kind, token, scope) in [
        (device.clone(), bearer(), CreateScope::Group),
        (device, internal(), CreateScope::Group),
        (RealmNodeKind::Server, bearer(), CreateScope::Group),
        (RealmNodeKind::Server, internal(), CreateScope::Document),
    ] {
        let mut config = holding(&[1]);
        config.ensure_node(node(3), kind.clone());
        let digest = config.digest().unwrap();
        let request = MetadataTransportMessage::ForwardCreateDocument {
            auth_token: Some(token),
            config_digest: digest,
            group_id,
            document_id: id,
            document_path: "datasets/new".to_string(),
            public: false,
            payload: CreateDocumentPayload::RoCrate {
                jsonld: "{}".to_string(),
            },
            commit_message: None,
        };
        let mut write = WriteServeOperation::new((node(3), local()), digest, request);
        write.first().unwrap();
        write.next(child(Ok::<_, GetConfigError>(config))).unwrap();
        let asked = write.next(child(Ok::<_, ForwardAuthError>(caller.clone())));
        let extras = PolicyRequestExtras::rest();
        let path = "datasets/new";
        let expected =
            AuthorizeCreateOperation::new(realm_id, &caller, extras, group_id, path, id, scope);
        assert_eq!(asked, Ok(Next::Call(IoCall::child(expected))), "{kind:?}");
    }
}

#[test]
fn busy_holder_refuses() {
    // A busy holder refuses the create of a request and stores nothing of it, but none of a job.
    use super::writes::WriteServeOperation;
    use crate::metadata::create_document::{
        CreateDocumentConfig, CreateDocumentError, CreateDocumentOperation, CreateDocumentResult,
    };
    use crate::metadata::create_entry::CreateEntryOperation;
    use crate::metadata::forward::replay::CreateRows;
    use aruna_core::metadata::api::CreateDocumentPayload;
    use aruna_ops_identity::auth::error::AuthorizeError;
    use aruna_ops_identity::forward::authorize::ForwardAuthError;
    let caller = caller_of(RealmId([1u8; 32]));
    let config = CreateDocumentConfig {
        actor: Actor {
            node_id: node(1),
            user_id: caller.user_id,
            realm_id: caller.realm_id,
        },
        group_id: ulid::Ulid::from_parts(2, 2),
        document_id: ulid::Ulid::from_parts(3, 3),
        document_path: "datasets/busy".to_string(),
        public: false,
        payload: CreateDocumentPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
    };
    let bearer = AuthToken::bearer("token").unwrap();
    for (auth_token, refusable) in [(AuthToken::internal(caller.clone()), false), (bearer, true)] {
        let request = MetadataTransportMessage::ForwardCreateDocument {
            auth_token: Some(auth_token),
            config_digest: digest(1),
            group_id: config.group_id,
            document_id: config.document_id,
            document_path: config.document_path.clone(),
            public: config.public,
            payload: config.payload.clone(),
            commit_message: None,
        };
        let holders = holding(&[1, 3]);
        let digest = holders.digest().unwrap();
        let mut write = WriteServeOperation::new((node(3), local()), digest, request);
        write.first().unwrap();
        for answer in [
            child(Ok::<_, GetConfigError>(holders)),
            child(Ok::<_, ForwardAuthError>(caller.clone())),
            child(Ok::<(), AuthorizeError>(())),
        ] {
            assert!(runs_child(write.next(answer)));
        }
        let mut create = CreateDocumentOperation::new_forwarded(config.clone());
        create.refusable = refusable;
        let entry = CreateEntryOperation::new(create, Some(config.actor.node_id));
        assert_eq!(
            write.next(child(Ok::<Option<CreateRows>, IoError>(None))),
            Ok(Next::Call(IoCall::child(entry)))
        );
        let busy = CreateDocumentError::MetadataError(MetadataError::NodeBusy);
        assert_eq!(
            write.next(child(Err::<CreateDocumentResult, _>(busy))),
            Ok(Next::Done(MetadataTransportMessage::ForwardedCreateBusy))
        );
    }
}

// A node that has left a shard may still have an entry of then. Asked for other shards, it leaves
// that document out of what its reverse indexes answer.
#[tokio::test]
async fn left_entry_withheld() {
    use crate::metadata::secondary_ids::tests::mapping;
    use crate::tests::metadata::record_bytes;
    use aruna_core::keyspaces::{DATA_LINK_KEYSPACE, ID_MAPPING_KEYSPACE, REALM_CONFIG_KEYSPACE};
    use aruna_core::metadata::api::{LinkNodeRequest, LinkQuery};
    use aruna_core::storage_entries::registry_write_entries;
    use aruna_core::structs::persistent_id::{persistent_id_key, secondary_index_entries};
    use aruna_core::structs::secondary_id::{
        IdentifierOrigin, SecondaryIdKind, SecondaryIdentifier,
    };
    use aruna_core::structs::storage::data::link::{LinkPosting, LinkScope, posting_key};
    use aruna_runner::driver::drive;
    use aruna_runner::testing::{memory_context, seed_open_access, write_entries};
    use ulid::Ulid;

    let realm_id = RealmId([1; 32]);
    let shard = |shard| PlacementRef {
        strategy_id: Ulid::from_parts(9, 9),
        shard,
    };
    let context = memory_context();
    let row = record_bytes(Ulid::from_parts(3, 3), 5);
    let mut record: MetadataRegistryRecord = postcard::from_bytes(&row).unwrap();
    (record.public, record.placement) = (true, shard(4));
    let scope = (realm_id, record.group_id, node(1));
    seed_open_access(&context, scope, "/denied", None, Vec::new()).await;
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    config.ensure_node(node(1), RealmNodeKind::Server);
    config.ensure_node(node(2), RealmNodeKind::Server);
    let config = config.to_bytes(&actor(node(1))).unwrap();

    let (kind, value) = (SecondaryIdKind::Doi, "10.1/x".to_string());
    let mut named = mapping(record.document_id);
    let doi = SecondaryIdentifier::new(kind, &value, None, IdentifierOrigin::Published);
    named.secondary_identifiers.insert(doi.unwrap());
    let set_id = Ulid::from_parts(8, 8);
    let link = LinkScope::Set { realm_id, set_id }.link("a/");
    let posting = LinkPosting {
        cursor: record.last_event_id,
        ..LinkPosting::default()
    };
    let mut rows = registry_write_entries(&record).unwrap();
    rows.extend(secondary_index_entries(&named));
    let key = persistent_id_key(record.document_id).into();
    rows.push((ID_MAPPING_KEYSPACE, key, named.to_bytes().unwrap().into()));
    let key = posting_key(&link.key(), record.document_id).into();
    rows.push((DATA_LINK_KEYSPACE, key, posting.to_bytes().unwrap().into()));
    let key = realm_id.as_bytes().to_vec().into();
    rows.push((REALM_CONFIG_KEYSPACE, key, config.into()));
    write_entries(&context.storage_handle, rows).await;

    let auth_token = None;
    let requests = [
        MetadataTransportMessage::LookupIdentifier {
            auth_token: auth_token.clone(),
            kind,
            value,
            endpoint: None,
        },
        MetadataTransportMessage::DataLinks {
            auth_token: auth_token.clone(),
            request: Box::new(LinkNodeRequest {
                queries: vec![LinkQuery::Exact(link)],
                parts_only: false,
                after: None,
                limit: 5,
                confirm: None,
            }),
        },
        MetadataTransportMessage::SetPreview {
            auth_token,
            set_id,
            limit: 5,
        },
    ];
    let mut counts = Vec::new();
    for request in requests {
        for asked in [4, 5] {
            let reply = ReadReply::of(&request).expect("a read");
            let read = CallerReadOperation::new(node(2), local(), request.clone(), reply);
            let read = read.within([shard(asked)].into_iter().collect());
            counts.push(match drive(read, &context).await.unwrap() {
                MetadataTransportMessage::IdentifierMatches { result } => result.unwrap().len(),
                MetadataTransportMessage::DataLinkResults { result } => {
                    result.unwrap().documents.len()
                }
                MetadataTransportMessage::SetPreviewResults { result } => {
                    result.unwrap().page.documents.len()
                }
                other => panic!("unexpected answer {other:?}"),
            });
        }
    }
    assert_eq!(counts, [1, 0, 1, 0, 1, 0], "its own shard and another one");
}

#[test]
fn asked_places_answered() {
    let ask = || MetadataTransportMessage::AskPlaces {
        asks: Vec::new(),
        servers: Default::default(),
    };
    let mut serve = ServeRequestOperation::new(node(2), local(), ask());
    assert!(runs_child(serve.first()));
    let result = Ok(vec![PlaceFound::Free]);
    let answer = MetadataTransportMessage::PlacesAnswered { result };
    let answered = serve.next(child(Ok::<_, IoError>(answer.clone())));
    assert_eq!(reply(answered), answer);
    let mut serve = ServeRequestOperation::new(node(2), no_realm(), ask());
    assert!(serve.first().is_err());
}
