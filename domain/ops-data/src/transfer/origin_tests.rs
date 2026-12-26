//! Tests origin reads: identifiers from the bucket's current metadata, and connector names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::keyspaces::{
    BUCKET_CREATION_KEYSPACE, BUCKET_METADATA_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::identifier::{
    IdentifierParser, IdentifierRule, IdentifierTarget,
};
use aruna_core::structs::storage::blob::{BackendRef, BucketInfo};
use aruna_core::structs::storage::bucket_metadata::StoredMetadata;
use aruna_core::structs::storage::format::{Compression, EncodingClass};
use aruna_runner::driver::DriverContext;

const BUCKET: &str = "bakrep";
const KEY: &str = "genes/SAMN15803895.faa.gz";

async fn put(context: &DriverContext, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    aruna_runner::testing::write_value(&context.storage_handle, key_space, key, value).await;
}

async fn read_origin(
    context: &DriverContext,
    realm_id: RealmId,
    bucket: &str,
    key: &str,
    version_id: Option<Ulid>,
) -> Result<OriginView, OriginError> {
    let operation = ReadOriginOperation::new(realm_id, bucket, key, version_id);
    aruna_runner::driver::drive(operation, context).await
}

/// A bucket with one version and database metadata whose rules find BioSample ids.
async fn seed(context: &DriverContext, actor: &Actor, listed: bool) -> Ulid {
    let bucket = BucketInfo {
        group_id: Ulid::from_bytes([2; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let name = BUCKET.as_bytes().to_vec();
    put(
        context,
        S3_BUCKET_KEYSPACE,
        name,
        bucket.to_bytes().unwrap(),
    )
    .await;
    let version_id = Ulid::from_bytes([3; 16]);
    let version = BlobVersion::materialized(
        [4; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        actor.user_id,
        None,
    );
    let row = VersionKey::new(BUCKET, KEY, version_id).to_bytes().unwrap();
    put(
        context,
        BLOB_VERSIONS_KEYSPACE,
        row,
        version.to_bytes().unwrap(),
    )
    .await;

    let parser = IdentifierParser {
        rules: vec![IdentifierRule {
            name: "BioSample".to_string(),
            pattern: r"(?P<id>SAM(?:N|EA|D)\d+)".to_string(),
            target: IdentifierTarget::Key,
            url_template: "https://www.ebi.ac.uk/biosamples/samples/{id}".to_string(),
        }],
    };
    let metadata = BucketMetadata {
        database: true,
        dataset: Some(Ulid::from_bytes([9; 16])),
        parser: Some(parser),
    };
    let stored = StoredMetadata {
        incarnation: 0,
        metadata,
    };
    put(
        context,
        BUCKET_METADATA_KEYSPACE,
        BUCKET.as_bytes().to_vec(),
        stored.to_bytes().unwrap(),
    )
    .await;
    if !listed {
        // The bucket is created again under its name: the old metadata no longer applies.
        put(
            context,
            BUCKET_CREATION_KEYSPACE,
            BUCKET.as_bytes().to_vec(),
            Ulid::from_bytes([9; 16]).to_bytes().to_vec(),
        )
        .await;
    }
    version_id
}

fn test_context() -> DriverContext {
    aruna_runner::testing::memory_context()
}

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes([1; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([8; 16]), realm_id),
        realm_id,
    }
}

// A source names its connector by display name and its import job, never the connector's settings.
#[tokio::test]
async fn connector_name_read() {
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::StagingStrategy;
    let context = test_context();
    let actor = actor();
    seed(&context, &actor, true).await;
    let (group_id, connector_id) = (Ulid::from_bytes([2; 16]), Ulid::from_bytes([5; 16]));
    let endpoint = "https://reader:hunter2@s3.example.org/?token=letmein";
    let connector = SourceConnector::new(
        connector_id,
        group_id,
        "BakRep mirror".to_string(),
        SourceConnectorKind::S3,
        std::collections::HashMap::from([
            ("endpoint".to_string(), endpoint.to_string()),
            ("bucket".to_string(), "bakrep".to_string()),
        ]),
        SystemTime::UNIX_EPOCH,
        actor.user_id,
    );
    let key = source_connector_key(group_id, connector_id).to_vec();
    put(
        &context,
        SOURCE_INDEX_KEYSPACE,
        key,
        connector.to_bytes().unwrap(),
    )
    .await;
    let observed = aruna_core::structs::execution::source_access::SourceMetadata {
        content_length: 3,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let binding = crate::connectors::descriptor::build_source_binding(
        StagingStrategy::Reference,
        &connector,
        &observed,
        "genes/b.faa".to_string(),
        Some(actor.node_id),
        Some(connector_id),
    );
    let job_id = Some(Ulid::from_bytes([6; 16]));
    let origin = VersionOrigin::Source { job_id };
    let now = SystemTime::UNIX_EPOCH;
    let version = BlobVersion::reference(binding, observed, now, actor.user_id, now)
        .with_origin(Some(origin.clone()));
    let version_id = Ulid::from_bytes([4; 16]);
    let row = VersionKey::new(BUCKET, "b.faa", version_id)
        .to_bytes()
        .unwrap();
    put(
        &context,
        BLOB_VERSIONS_KEYSPACE,
        row,
        version.to_bytes().unwrap(),
    )
    .await;

    let view = read_origin(&context, actor.realm_id, BUCKET, "b.faa", Some(version_id))
        .await
        .unwrap();
    assert_eq!(view.origin, Some(origin.clone()));
    let place = &view.source.as_ref().unwrap().sources[0];
    assert_eq!(place.connector_id, Some(connector_id));
    assert_eq!(place.connector_name.as_deref(), Some("BakRep mirror"));
    for recorded in [
        format!("{:?}", view.origin),
        format!("{:?}", place.connector_name),
    ] {
        assert!(!recorded.contains("hunter2") && !recorded.contains("letmein"));
    }
}

#[tokio::test]
async fn database_identifiers_read() {
    for listed in [true, false] {
        let context = test_context();
        let actor = actor();
        let realm_id = actor.realm_id;
        let version_id = seed(&context, &actor, listed).await;
        let view = read_origin(&context, realm_id, BUCKET, KEY, Some(version_id))
            .await
            .unwrap();
        if !listed {
            assert_eq!(view.bucket_metadata, None);
            assert!(view.identifiers.is_empty());
            assert!(view.projection.is_empty());
            continue;
        }
        let metadata = view.bucket_metadata.as_ref().unwrap();
        assert!(metadata.database);
        assert_eq!(metadata.dataset, Some(Ulid::from_bytes([9; 16])));
        let url = "https://www.ebi.ac.uk/biosamples/samples/SAMN15803895";
        assert_eq!(view.identifiers.len(), 1);
        assert_eq!(view.identifiers[0].value, "SAMN15803895");
        assert_eq!(view.identifiers[0].url, url);
        assert_eq!(
            view.projection,
            vec![OriginProjection::Identifier {
                name: "BioSample".to_string(),
                value: "SAMN15803895".to_string(),
                url: url.to_string(),
            }]
        );
    }
}

// An encrypted upload that nobody read yet has its size in the rows of its archive.
#[test]
fn pending_location_read() {
    use aruna_core::keyspaces::PENDING_LOCATION_KEYSPACE;
    use aruna_core::structs::storage::blob::ArchiveKey;

    let actor = actor();
    let id = Ulid::from_parts(1, 1);
    let archive = ArchiveKey::new(id, BackendRef::node_default());
    let created = SystemTime::UNIX_EPOCH;
    let version = BlobVersion::pending(archive.clone(), created, actor.user_id, None);
    let mut read = ReadOriginOperation::new(actor.realm_id, BUCKET, KEY, Some(id));
    read.info = Some(aruna_test_harness::s3::bucket_info(id, actor.user_id));
    read.version = Some((id, version));
    let row = read_row(PENDING_LOCATION_KEYSPACE, archive.to_bytes());
    assert_eq!(read.read_size(), Ok(Next::Call(row)));
}
