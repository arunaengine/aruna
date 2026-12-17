//! Tests metadata transport messages: auth fields, secrets hidden from debug output and round trips.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

use super::*;
use crate::audit::{AuditPageEntry, AuditPageRequest};
use crate::metadata::MAX_TOKEN_LEN;
use crate::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use crate::structs::identity::realm::RealmId;
use crate::structs::storage::metadata_registry::{MetadataAuditOperation, MetadataAuditRecord};
use crate::user::id::UserId;

#[test]
fn transport_auth_fields() {
    assert_auth_token(MetadataTransportMessage::QueryGraphs {
        auth_token: Some(AuthToken::bearer("query-token").unwrap()),
        graph_iris: None,
        sparql: "ASK {}".to_string(),
    });
    assert_auth_token(MetadataTransportMessage::SearchGraphs {
        auth_token: Some(AuthToken::bearer("search-token").unwrap()),
        watermark: None,
        graph_iris: None,
        query: "dataset".to_string(),
        limit: 10,
        group_id: None,
    });
    assert_auth_token(MetadataTransportMessage::FilteredSearchGraphs {
        auth_token: Some(AuthToken::bearer("filtered-search-token").unwrap()),
        watermark: None,
        graph_iris: None,
        query: String::new(),
        limit: 10,
        predicate_iri: "http://schema.org/conformsTo".to_string(),
        object_iri: "https://example.com/profile".to_string(),
        group_id: None,
    });
    assert_auth_token(MetadataTransportMessage::SearchBuckets {
        auth_token: Some(AuthToken::bearer("bucket-token").unwrap()),
        query: "dataset".to_string(),
        key: None,
        extras: None,
        limit: 10,
        group_id: None,
        start_after: None,
        database: false,
    });
    assert_auth_token(MetadataTransportMessage::SearchObjects {
        auth_token: Some(AuthToken::bearer("object-token").unwrap()),
        query: "reads".to_string(),
        key_match: ObjectKeyMatch::Substring,
        bucket: Some("data".to_string()),
        limit: 10,
        start_after: None,
        as_of: SystemTime::UNIX_EPOCH,
    });
}

#[test]
fn writes_carry_authority() {
    // Every forwarded write carries the caller token to prevent an internal auth bypass.
    assert_auth_token(MetadataTransportMessage::ForwardCreateDocument {
        auth_token: Some(AuthToken::bearer("create-token").unwrap()),
        config_digest: [0; 32],
        group_id: Ulid::nil(),
        document_id: Ulid::nil(),
        document_path: "datasets/forwarded".to_string(),
        public: true,
        payload: CreateDocumentPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
        commit_message: None,
    });
    assert_auth_token(MetadataTransportMessage::ForwardUpdateDocument {
        auth_token: Some(AuthToken::bearer("update-token").unwrap()),
        config_digest: [0; 32],
        document_id: Ulid::nil(),
        public: None,
        mutation: UpdateDocumentMutation::UpsertDataEntity {
            jsonld: "{}".to_string(),
        },
        expected_revision: None,
        commit_message: None,
    });
    assert_auth_token(MetadataTransportMessage::ForwardDeleteDocument {
        auth_token: Some(AuthToken::bearer("delete-token").unwrap()),
        config_digest: [0; 32],
        document_id: Ulid::nil(),
    });
    assert_auth_token(MetadataTransportMessage::ForwardExportDocument {
        auth_token: Some(AuthToken::bearer("export-token").unwrap()),
        config_digest: [0; 32],
        document_id: Ulid::nil(),
        view: RoCrateExportView::Raw,
        metadata_bytes: 16 * 1024 * 1024,
        limit: None,
        offset: None,
        after: None,
    });
    assert_auth_token(MetadataTransportMessage::ForwardTokenRevocation {
        auth_token: AuthToken::bearer("revoke-token").unwrap(),
        token: crate::compute::Secret::new("target-token"),
    });
}

#[test]
fn revocation_debug_hidden() {
    let message = MetadataTransportMessage::ForwardTokenRevocation {
        auth_token: AuthToken::bearer("caller-token").unwrap(),
        token: crate::compute::Secret::new("target-token"),
    };
    let shown = format!("{message:?}");
    assert!(!shown.contains("caller-token"));
    assert!(!shown.contains("target-token"));
}

#[test]
fn revocation_wire_same() {
    let token = crate::compute::Secret::new("target-token");
    assert_eq!(
        postcard::to_allocvec(&token).unwrap(),
        postcard::to_allocvec("target-token").unwrap()
    );
}

#[test]
fn setting_debug_hidden() {
    let message = MetadataTransportMessage::OpenSetting {
        target: DocumentTarget::RealmConfig {
            realm_id: RealmId::from_bytes([1; 32]),
        },
        bytes: crate::compute::SecretBytes::new(vec![201; 32]),
    };
    assert!(!format!("{message:?}").contains("201, 201"));
}

#[test]
fn setting_wire_same() {
    let bytes = crate::compute::SecretBytes::new(vec![201; 32]);
    assert_eq!(
        postcard::to_allocvec(&bytes).unwrap(),
        postcard::to_allocvec(&vec![201u8; 32]).unwrap()
    );
}

#[test]
fn tokenless_profile_export() {
    // The validation channel asserts no user at all; a token field here
    // would be a peer-asserted identity the responder cannot verify.
    let value = serde_json::to_value(MetadataTransportMessage::ForwardExportProfile {
        config_digest: [0; 32],
        profile_id: Ulid::nil(),
        expected_revision: Ulid::nil(),
        metadata_bytes: 1024,
    })
    .unwrap();
    let fields = value
        .as_object()
        .and_then(|variants| variants.values().next())
        .and_then(|variant| variant.as_object())
        .unwrap();

    assert!(!fields.contains_key("auth_token"));
    assert!(!fields.contains_key("auth_context"));
}

#[test]
fn profile_export_roundtrips() {
    // The asker's bound travels with the request and caps the body the asker reads.
    let message = MetadataTransportMessage::ForwardExportProfile {
        config_digest: [2; 32],
        profile_id: Ulid::from_bytes([5u8; 16]),
        expected_revision: Ulid::from_bytes([6u8; 16]),
        metadata_bytes: 4096,
    };
    let bytes = postcard::to_allocvec(&message).unwrap();

    assert_eq!(decode_message(&bytes).unwrap(), message);
    assert_eq!(
        request_shape(&message).body_cap,
        Some(metadata_body_limit(4096))
    );
}

#[test]
fn create_round_trips() {
    let message = MetadataTransportMessage::ForwardCreateDocument {
        auth_token: Some(AuthToken::bearer("create-token").unwrap()),
        config_digest: [0; 32],
        group_id: Ulid::from_bytes([3u8; 16]),
        document_id: Ulid::from_bytes([4u8; 16]),
        document_path: "datasets/forwarded".to_string(),
        public: false,
        payload: CreateDocumentPayload::Scaffold {
            name: "Forwarded".to_string(),
            description: "Placed by a holder".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        commit_message: Some("Add run 42".to_string()),
    };
    let bytes = postcard::to_allocvec(&message).unwrap();

    assert_eq!(
        postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
        message
    );
}

#[test]
fn token_revoke_roundtrip() {
    for response in [
        MetadataTransportMessage::ForwardedTokenRevoked,
        MetadataTransportMessage::TokenRevocationCapacity,
    ] {
        let bytes = postcard::to_allocvec(&response).unwrap();

        assert_eq!(
            postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
            response
        );
    }
}

#[test]
fn history_capacity_roundtrip() {
    let message = MetadataTransportMessage::MetadataHistoryCapacity;
    let bytes = postcard::to_allocvec(&message).unwrap();

    assert_eq!(
        postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
        message
    );
}

#[test]
fn path_lookup_roundtrip() {
    let message = MetadataTransportMessage::ForwardPathLookup {
        auth_token: Some(AuthToken::bearer("path-token").unwrap()),
        group_id: Ulid::from_bytes([3u8; 16]),
        document_path: "datasets/private".to_string(),
        config_digest: [4u8; 32],
    };
    let bytes = postcard::to_allocvec(&message).unwrap();

    assert_eq!(
        postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
        message
    );
}

#[test]
fn path_resolution_roundtrip() {
    let message = MetadataTransportMessage::ForwardPathResolution {
        auth_token: Some(AuthToken::bearer("path-token").unwrap()),
        group_id: Ulid::from_bytes([3u8; 16]),
        document_path: "datasets/private".to_string(),
        config_digest: [4u8; 32],
    };
    let bytes = postcard::to_allocvec(&message).unwrap();

    assert_eq!(
        postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
        message
    );
}

#[test]
fn read_errors_roundtrip() {
    for error in [
        MetadataReadError::Unauthorized,
        MetadataReadError::Forbidden,
        MetadataReadError::NotFound,
        MetadataReadError::Unavailable,
    ] {
        let query = MetadataTransportMessage::QueryResults { result: Err(error) };
        let search = MetadataTransportMessage::SearchResults { result: Err(error) };
        let buckets = MetadataTransportMessage::BucketSearchResults { result: Err(error) };
        let objects = MetadataTransportMessage::ObjectSearchResults { result: Err(error) };

        for message in [query, search, buckets, objects] {
            let bytes = postcard::to_allocvec(&message).unwrap();
            assert_eq!(
                postcard::from_bytes::<MetadataTransportMessage>(&bytes).unwrap(),
                message
            );
        }
    }
}

#[test]
fn legacy_reject_stable() {
    assert_eq!(
        postcard::to_allocvec(&MetadataTransportMessage::Reject(String::new())).unwrap(),
        vec![9, 0]
    );
    assert_eq!(
        postcard::to_allocvec(&MetadataTransportMessage::UpdateInvalidInput {
            message: String::new(),
        })
        .unwrap(),
        vec![10, 0]
    );
    assert_eq!(
        postcard::to_allocvec(&MetadataTransportMessage::SearchBuckets {
            auth_token: None,
            query: String::new(),
            key: None,
            extras: None,
            limit: 0,
            group_id: None,
            start_after: None,
            database: false,
        })
        .unwrap(),
        vec![12, 0, 0, 0, 0, 0, 0, 0, 0]
    );
}

#[test]
fn oversized_tokens_rejected() {
    let oversized = "x".repeat(MAX_TOKEN_LEN + 1);

    assert!(AuthToken::bearer(oversized).is_err());
}

#[test]
fn audit_variants_match() {
    let messages = [
        (
            MetadataTransportMessage::ForwardAuditPage {
                request: AuditPageRequest {
                    auth_token: None,
                    config_digest: [0; 32],
                    realm_id: RealmId([0; 32]),
                    group_id: Ulid::nil(),
                    document_id: None,
                    start_after: None,
                    limit: 1,
                },
            },
            AUDIT_REQUEST_VARIANT,
        ),
        (
            MetadataTransportMessage::ForwardedAuditPage {
                result: Ok(AuditPageResponse {
                    records: Vec::new(),
                    next_start_after: None,
                }),
            },
            AUDIT_RESPONSE_VARIANT,
        ),
    ];

    for (message, expected) in messages {
        let bytes = postcard::to_allocvec(&message).unwrap();
        assert_eq!(postcard::from_bytes::<u32>(&bytes).unwrap(), expected);
        assert_eq!(frame_class(&message), AUDIT_FRAME);
    }
}

#[test]
fn bearer_round_trips() {
    let token = AuthToken::bearer("bearer-token").unwrap();
    let bytes = postcard::to_allocvec(&token).unwrap();

    let decoded = postcard::from_bytes::<AuthToken>(&bytes).unwrap();

    assert_eq!(decoded, token);
    let AuthToken::Bearer(bearer) = decoded else {
        panic!("expected bearer token");
    };
    assert_eq!(bearer.as_str(), "bearer-token");
}

#[test]
fn internal_auth_roundtrip() {
    let realm_id = RealmId([7; 32]);
    let auth = AuthContext {
        user_id: UserId::new(Ulid::from_bytes([8; 16]), realm_id),
        realm_id,
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("/{realm_id}/g/**"),
            permission: Permission::READ,
        }]),
        session: None,
    };
    let token = AuthToken::internal(auth);
    let bytes = postcard::to_allocvec(&token).unwrap();

    assert_eq!(postcard::from_bytes::<AuthToken>(&bytes).unwrap(), token);
}

#[test]
fn oversized_decode_rejected() {
    #[derive(Serialize)]
    enum RawAuthToken {
        Bearer(String),
    }

    #[derive(Serialize)]
    enum RawTransportMessage {
        QueryGraphs {
            auth_token: Option<RawAuthToken>,
            graph_iris: Option<Vec<String>>,
            sparql: String,
        },
    }

    let bytes = postcard::to_allocvec(&RawTransportMessage::QueryGraphs {
        auth_token: Some(RawAuthToken::Bearer("x".repeat(MAX_TOKEN_LEN + 1))),
        graph_iris: None,
        sparql: "ASK {}".to_string(),
    })
    .unwrap();

    assert!(postcard::from_bytes::<MetadataTransportMessage>(&bytes).is_err());
}

/// The realm documents as realm nodes sent them before the node display names.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct EarlierDocuments {
    realm_config: Vec<u8>,
    realm_authorization: Option<Vec<u8>>,
    owner: Option<Vec<u8>>,
    groups: Vec<DeviceGroupDocuments>,
    node_infos: Vec<NodeInfoDocument>,
    management_urls: Vec<String>,
    clock: AdminDocumentClock,
}

fn documents(names: &[(u8, &str)]) -> RealmDocuments {
    RealmDocuments {
        realm_config: vec![1, 2, 3],
        realm_authorization: None,
        owner: Some(vec![4]),
        groups: Vec::new(),
        node_infos: Vec::new(),
        management_urls: vec!["https://m.example".to_string()],
        clock: AdminDocumentClock::default(),
        node_names: names
            .iter()
            .map(|(seed, name)| {
                let node = iroh::SecretKey::from_bytes(&[*seed; 32]).public();
                (node, name.to_string())
            })
            .collect(),
        node_places: Default::default(),
    }
}

fn placed(documents: &mut RealmDocuments) {
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let place = crate::structs::identity::realm::NodePlace {
        name: Some("Giessen".to_string()),
        coordinates: None,
    };
    documents.node_places.insert(node, place);
}

fn earlier(documents: &RealmDocuments) -> EarlierDocuments {
    EarlierDocuments {
        realm_config: documents.realm_config.clone(),
        realm_authorization: documents.realm_authorization.clone(),
        owner: documents.owner.clone(),
        groups: documents.groups.clone(),
        node_infos: documents.node_infos.clone(),
        management_urls: documents.management_urls.clone(),
        clock: documents.clock.clone(),
    }
}

fn fetched(documents: RealmDocuments) -> Vec<u8> {
    postcard::to_allocvec(&MetadataTransportMessage::FetchedRealmDocuments {
        result: Ok(documents),
    })
    .unwrap()
}

#[test]
fn realm_documents_compatible() {
    // Nodes and devices upgrade one by one, so each must read the other's reply.
    let named = documents(&[(2, "Lab laptop")]);
    let bytes = fetched(named.clone());
    let (variant, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
    let read_by_older: Result<EarlierDocuments, SyncRefusal> = postcard::from_bytes(rest).unwrap();
    assert_eq!(read_by_older, Ok(earlier(&named)));

    let plain = documents(&[]);
    let older_reply = [
        postcard::to_allocvec(&variant).unwrap(),
        postcard::to_allocvec(&Ok::<_, SyncRefusal>(earlier(&plain))).unwrap(),
    ]
    .concat();
    assert_eq!(
        decode_message(&older_reply).unwrap(),
        MetadataTransportMessage::FetchedRealmDocuments { result: Ok(plain) }
    );

    // A realm node of the build before the places sends the names but no places.
    let mut with_place = named.clone();
    placed(&mut with_place);
    let bytes = fetched(with_place);
    let (_, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
    let read_by_older: Result<EarlierDocuments, SyncRefusal> = postcard::from_bytes(rest).unwrap();
    assert_eq!(read_by_older, Ok(earlier(&named)));
    let names_only = fetched(named.clone());
    let names_only = &names_only[..names_only.len() - 1];
    assert_eq!(
        decode_message(names_only).unwrap(),
        MetadataTransportMessage::FetchedRealmDocuments { result: Ok(named) }
    );
}

#[test]
fn refuses_truncated_names() {
    // Padding a reply cut inside its names would install a name nobody set.
    let bytes = fetched(documents(&[(2, "Lab laptop")]));
    let without_places = &bytes[..bytes.len() - 1];
    assert!(decode_message(&without_places[..without_places.len() - 1]).is_err());
    // Padding a reply cut inside its places would install a place nobody set.
    let mut with_place = documents(&[]);
    placed(&mut with_place);
    let bytes = fetched(with_place);
    assert!(decode_message(&bytes[..bytes.len() - 1]).is_err());
    // Other messages never get the padding.
    let request = postcard::to_allocvec(&MetadataTransportMessage::FetchRealmDocuments {
        auth_token: AuthToken::bearer("token").unwrap(),
    })
    .unwrap();
    assert!(decode_message(&request[..request.len() - 1]).is_err());
}

#[test]
fn rejects_large_audit() {
    let message = MetadataTransportMessage::ForwardedAuditPage {
        result: Ok(AuditPageResponse {
            records: vec![AuditPageEntry {
                key: vec![0u8; crate::audit::AUDIT_KEY_BYTES],
                record: MetadataAuditRecord {
                    realm_id: RealmId([1u8; 32]),
                    group_id: Ulid::from_bytes([2u8; 16]),
                    document_id: Ulid::from_bytes([3u8; 16]),
                    graph_iri: "x".repeat(MAX_PAGE_BYTES + AUDIT_FRAME_OVERHEAD),
                    user_id: UserId::local(Ulid::from_bytes([4u8; 16]), RealmId([1u8; 32])),
                    node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
                    operation: MetadataAuditOperation::Create,
                    occurred_at_ms: 0,
                    details: None,
                },
            }],
            next_start_after: None,
        }),
    };

    assert!(encode_message(&message).is_err());
}

fn assert_auth_token(message: MetadataTransportMessage) {
    let value = serde_json::to_value(message).unwrap();
    let fields = value
        .as_object()
        .and_then(|variants| variants.values().next())
        .and_then(|variant| variant.as_object())
        .unwrap();

    assert!(fields.contains_key("auth_token"));
    assert!(!fields.contains_key("auth_context"));
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(0x3e7a_2026),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn arbitrary_frames_decode(class in 0u8..3, bytes in frame_bytes()) {
        // Bytes are compared, not values: a decoded float may be NaN. The input itself may be
        // longer or shorter than its encoding: trailing bytes, padded varints, carried nanos.
        if let Ok(message) = decode_message(&bytes)
            && let Ok(encoded) = encode_message(&message)
        {
            let again = decode_message(&encoded).unwrap();
            prop_assert_eq!(encode_message(&again), Ok(encoded));
        }
        if let Ok(message) = decode_frame(class, &bytes) {
            prop_assert_eq!(frame_class(&message), class);
            let plain = decode_message(&bytes).unwrap();
            prop_assert_eq!(encode_message(&plain), encode_message(&message));
        }
        if let Ok(answer) = decode_answer(&bytes) {
            let plain = decode_message(&bytes).unwrap();
            match answer {
                // Only an export header followed by its body becomes an export answer.
                MetadataTransportMessage::ExportAnswer { .. } => {
                    let forwarded =
                        matches!(plain, MetadataTransportMessage::ForwardedExport { .. });
                    prop_assert!(forwarded);
                }
                answer => prop_assert_eq!(encode_message(&plain), encode_message(&answer)),
            }
        }
    }

    #[test]
    fn variant_check_exact(
        payload in vec(variant_byte(), POSTCARD_VARIANT_BYTES),
        length in frame_length(),
    ) {
        let prefix = &payload[..variant_prefix(&payload, length)];
        let expected = match variant_oracle(prefix) {
            _ if prefix.is_empty() => Ok(()),
            None => Err("metadata frame variant is invalid".to_string()),
            Some(variant) if length > audit_frame_cap() && (variant == 31 || variant == 32) => {
                Err("metadata audit frame exceeds maximum size".to_string())
            }
            Some(_) => Ok(()),
        };
        prop_assert_eq!(check_variant(prefix, length), expected);
    }

    #[test]
    fn frame_round_trips(message in message()) {
        let frame = encode_frame(&message).unwrap();
        let (class, payload) = (frame[0], &frame[5..]);
        let length = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
        prop_assert_eq!(class, frame_class(&message));
        prop_assert_eq!(length, payload.len());
        prop_assert_eq!(message_size(&message).unwrap(), length);
        prop_assert_eq!(check_header(class, length, INBOUND_FRAME_BYTES), Ok(()));
        let prefix = &payload[..variant_prefix(payload, length)];
        prop_assert_eq!(check_variant(prefix, length), Ok(()));
        prop_assert_eq!(decode_frame(class, payload), Ok(message.clone()));
        if !matches!(message, MetadataTransportMessage::ForwardedExport { .. }) {
            prop_assert_eq!(decode_answer(payload), Ok(message.clone()));
        }
        prop_assert_eq!(
            decode_frame(class ^ 1, payload),
            Err("metadata frame class does not match message".to_string())
        );
        prop_assert!(decode_message(&payload[..length - 1]).is_err());
    }
}

#[test]
fn header_limits_exact() {
    let cap = audit_frame_cap();
    for class in 0..=u8::MAX {
        let known = class == STANDARD_FRAME || class == AUDIT_FRAME;
        assert_eq!(check_header(class, 0, MAX_MESSAGE_SIZE).is_ok(), known);
    }
    let too_large = Err("metadata frame exceeds maximum size".to_string());
    let audit_large = Err("metadata audit frame exceeds maximum size".to_string());
    let limit = INBOUND_FRAME_BYTES;
    assert_eq!(
        check_header(STANDARD_FRAME, MAX_MESSAGE_SIZE, limit),
        Ok(())
    );
    assert_eq!(
        check_header(STANDARD_FRAME, MAX_MESSAGE_SIZE + 1, limit),
        too_large
    );
    assert_eq!(check_header(STANDARD_FRAME, 100, 100), Ok(()));
    assert_eq!(check_header(STANDARD_FRAME, 101, 100), too_large);
    assert_eq!(
        check_header(STANDARD_FRAME, usize::MAX, usize::MAX),
        too_large
    );
    assert_eq!(check_header(AUDIT_FRAME, cap, MAX_MESSAGE_SIZE), Ok(()));
    assert_eq!(
        check_header(AUDIT_FRAME, cap + 1, MAX_MESSAGE_SIZE),
        audit_large
    );
}

#[test]
fn export_body_bounds() {
    let body: Vec<u8> = (0..16).collect();
    for (declared, early) in [(17, true), (u64::MAX, true), (0, false), (16, false)] {
        let header = encode_message(&MetadataTransportMessage::ForwardedExport {
            result: Ok(declared),
        })
        .unwrap();
        let error = decode_answer(&[header, body.clone()].concat()).unwrap_err();
        assert_eq!(
            error == "metadata export body ends early",
            early,
            "{declared}: {error}"
        );
    }
    let refused = encode_message(&MetadataTransportMessage::ForwardedExport {
        result: Err(MetadataReadError::NotFound),
    })
    .unwrap();
    assert_eq!(
        decode_answer(&refused),
        Ok(MetadataTransportMessage::ExportAnswer {
            result: Err(MetadataReadError::NotFound),
        })
    );
}

#[test]
fn export_answer_refused() {
    // A peer sends an export header and its body; only this node reads them into an answer.
    let asked = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let reply = |message: MetadataTransportMessage| {
        let answer = crate::events::MetadataAnswer {
            peer: asked,
            elapsed: Duration::ZERO,
            result: Ok(encode_message(&message).unwrap()),
        };
        let event = Event::Net(NetEvent::MetadataAnswer(Box::new(answer)));
        peer_reply(asked, IoResult::Event(Box::new(event))).unwrap()
    };

    assert_eq!(
        reply(MetadataTransportMessage::ForwardedExport {
            result: Err(MetadataReadError::NotFound),
        }),
        Ok(MetadataTransportMessage::ExportAnswer {
            result: Err(MetadataReadError::NotFound),
        })
    );
    assert_eq!(
        reply(MetadataTransportMessage::ExportAnswer {
            result: Err(MetadataReadError::NotFound),
        }),
        Err(PeerRequestError::Failed(MetadataError::Backend(
            "metadata export answer is not a wire message".to_string()
        )))
    );
    assert_eq!(
        reply(MetadataTransportMessage::SyncMirrorCreated),
        Ok(MetadataTransportMessage::SyncMirrorCreated)
    );
}

#[test]
fn foreign_answer_refused() {
    // The answer names the peer the transport read it from; only the asked peer's answer counts.
    let asked = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let other = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let bytes = encode_message(&MetadataTransportMessage::SyncMirrorCreated).unwrap();
    let answer = |peer| {
        IoResult::Event(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
            crate::events::MetadataAnswer {
                peer,
                elapsed: Duration::ZERO,
                result: Ok(bytes.clone()),
            },
        )))))
    };

    assert_eq!(
        peer_reply(asked, answer(asked)).unwrap(),
        Ok(MetadataTransportMessage::SyncMirrorCreated)
    );
    assert_eq!(
        peer_reply(asked, answer(other)).unwrap(),
        Err(PeerRequestError::Failed(MetadataError::Backend(
            "the answer came from another peer".to_string()
        )))
    );
}

// The bytes the inbound reader takes before it checks the variant: up to the end of the varint.
fn variant_prefix(payload: &[u8], length: usize) -> usize {
    let end = length.min(POSTCARD_VARIANT_BYTES);
    let mut read = 0;
    while read < end && (read == 0 || !variant_read(&payload[..read])) {
        read += 1;
    }
    read
}

// A strict varint that ends on the last byte of `prefix` and fits a `u32`.
fn variant_oracle(prefix: &[u8]) -> Option<u64> {
    let (last, head) = prefix.split_last()?;
    if last & 0x80 != 0 || head.iter().any(|byte| byte & 0x80 == 0) {
        return None;
    }
    let value = prefix
        .iter()
        .rev()
        .fold(0u64, |value, byte| value << 7 | u64::from(byte & 0x7f));
    (value <= u64::from(u32::MAX)).then_some(value)
}

fn variant_byte() -> impl Strategy<Value = u8> {
    prop_oneof![
        any::<u8>(),
        0x80u8..=0xff,
        Just(31),
        Just(32),
        Just(0x0f),
        Just(0x10)
    ]
}

fn frame_length() -> impl Strategy<Value = usize> {
    let cap = audit_frame_cap();
    prop_oneof![0usize..8, Just(cap), Just(cap + 1), Just(MAX_MESSAGE_SIZE)]
}

fn frame_bytes() -> impl Strategy<Value = Vec<u8>> {
    // A small first byte names a real variant, which uniform bytes rarely reach.
    prop_oneof![
        vec(any::<u8>(), 0..256),
        (0u8..0x60, vec(any::<u8>(), 0..256))
            .prop_map(|(variant, rest)| [vec![variant], rest].concat()),
    ]
}

fn message() -> impl Strategy<Value = MetadataTransportMessage> {
    prop_oneof![
        Just(MetadataTransportMessage::SyncMirrorCreated),
        (
            "[ -~]{0,64}",
            proptest::option::of(vec("[ -~]{0,16}", 0..3)),
            any::<bool>()
        )
            .prop_map(|(sparql, graph_iris, token)| {
                MetadataTransportMessage::QueryGraphs {
                    auth_token: token.then(|| AuthToken::bearer("peer-token").unwrap()),
                    graph_iris,
                    sparql,
                }
            }),
        any::<Option<u64>>().prop_map(|length| MetadataTransportMessage::ForwardedExport {
            result: length.ok_or(MetadataReadError::NotFound),
        }),
        (
            any::<[u8; 32]>(),
            any::<u128>(),
            proptest::option::of(vec(any::<u8>(), 0..8)),
            any::<usize>()
        )
            .prop_map(|(digest, group, start_after, limit)| {
                MetadataTransportMessage::ForwardAuditPage {
                    request: AuditPageRequest {
                        auth_token: None,
                        config_digest: digest,
                        realm_id: RealmId(digest),
                        group_id: Ulid(group),
                        document_id: None,
                        start_after,
                        limit,
                    },
                }
            }),
        proptest::option::of(vec(any::<u8>(), 0..8)).prop_map(|next_start_after| {
            MetadataTransportMessage::ForwardedAuditPage {
                result: Ok(AuditPageResponse {
                    records: Vec::new(),
                    next_start_after,
                }),
            }
        }),
    ]
}
