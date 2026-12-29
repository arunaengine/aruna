//! Tests bucket replication: sync modes, quotas, permission rechecks, cycles and repairs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_api::routes::access::credentials::CreatePathRestriction;
use aruna_api::routes::access::groups::AddMemberRequest;
use aruna_api::routes::info::{RealmInfoResponse, RealmQuotaConfig, RealmQuotaOverride};
use aruna_api::routes::sync::{
    ApiReferenceHandling, ApiSyncMode, CreateSyncRequest, SyncDetailResponse,
    SyncRelationshipResponse, SyncSourceRequest, SyncTargetRequest,
};
use aruna_clock::unix_timestamp_millis;
use aruna_core::compute::SecretBytes;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::key_seal::{SealedSecret, open_sealed};
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, MIRROR_REPAIR_KEYSPACE,
    RELATIONSHIP_IN_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE, REPLICATION_JOB_KEYSPACE,
    REPLICATION_OBLIGATION_KEYSPACE, S3_BUCKET_KEYSPACE, USAGE_STATS_KEYSPACE,
};
use aruna_core::metadata::protocol::mirror_created_answer;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::StagingStrategy;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::storage::abe::GRANT_PURPOSE;
use aruna_core::structs::storage::abe_access::KeyGrant;
use aruna_core::structs::storage::blob::{
    BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BlobVersionState, BucketInfo,
    CurrentVersionPointer, VersionKey, bucket_permission_path, group_permission_path,
};
use aruna_core::structs::storage::encryption::public_key_of;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::mirror_repair::{
    RECONCILE_GRACE, SyncMirrorIntent, SyncMirrorRecord, repair_entry,
};
use aruna_core::structs::storage::replication_queue::{
    LiveObligationRecord, ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode,
    live_obligation_key,
};
use aruna_core::structs::storage::usage::UsageCounters;
use aruna_core::structs::sync_relationship::{SyncRelationship, SyncState, sync_relationship_key};
use aruna_core::user::id::UserId;
use aruna_kpabe::envelope::Envelope;
use aruna_kpabe::scheme::UserKey;
use aruna_ops_data::replication::mirror_repair::drain::RestoreTimerOperation;
use aruna_ops_data::replication::source_rules::SourceAuthOperation;
use aruna_ops_data::replication::version_replication::ReplicateScopeOperation;
use aruna_ops_data::transfer::sharding::maintain_ranges;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    CompletedMultipartUpload, CompletedPart, DeleteMarkerReplication,
    DeleteMarkerReplicationStatus, Destination, ReplicationConfiguration, ReplicationRule,
    ReplicationRuleStatus,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::StatusCode;
use serde_json::{Value, json};
use shared::{
    JoinerNode, SeedNode, TestResult, bucket_arn, create_bearer_token, create_group_http,
    create_onboarding_secret, create_restricted_credentials, create_s3_credentials, s3_client,
    shutdown_pair, spawn_complete_joiner, spawn_complete_seed, wait_group_member, wait_realm_nodes,
    wait_until,
};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

fn error_code<T, E>(result: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> Option<String>
where
    E: ProvideErrorMetadata,
{
    result
        .as_ref()
        .err()
        .and_then(|err| err.as_service_error().and_then(|inner| inner.code()))
        .map(ToOwned::to_owned)
}

/// HTTP status of a failed S3 call, so a test can tell an absent object (404)
/// apart from a present but forbidden one (403).
fn error_status<T, E>(result: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> Option<u16> {
    result
        .as_ref()
        .err()
        .and_then(|err| err.raw_response())
        .map(|response| response.status().as_u16())
}

fn build_replication_configuration(
    destination_arn: String,
    rule_id: &str,
    replicate_delete_markers: bool,
) -> TestResult<ReplicationConfiguration> {
    let mut rule = ReplicationRule::builder()
        .id(rule_id)
        .priority(1)
        .status(ReplicationRuleStatus::Enabled)
        .destination(
            Destination::builder()
                .bucket(destination_arn)
                .build()
                .map_err(|err| std::io::Error::other(err.to_string()))?,
        );

    if replicate_delete_markers {
        rule = rule.delete_marker_replication(
            DeleteMarkerReplication::builder()
                .status(DeleteMarkerReplicationStatus::Enabled)
                .build(),
        );
    }

    ReplicationConfiguration::builder()
        .role("arn:aruna:replication-role")
        .rules(
            rule.build()
                .map_err(|err| std::io::Error::other(err.to_string()))?,
        )
        .build()
        .map_err(|err| std::io::Error::other(err.to_string()).into())
}

struct ReplicationHarness {
    seed: SeedNode,
    joiner: JoinerNode,
    seed_token: String,
    group_id: String,
    seed_client: S3Client,
    joiner_client: S3Client,
}

impl ReplicationHarness {
    async fn new(group_name: &str) -> TestResult<Self> {
        let seed = spawn_complete_seed().await?;
        let onboarding_secret =
            create_onboarding_secret(&seed, aruna_core::onboarding::OnboardingMode::Server).await?;
        let joiner = spawn_complete_joiner(&seed, onboarding_secret).await?;

        let seed_s3 = seed
            .s3
            .as_ref()
            .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
        let joiner_s3 = joiner
            .s3
            .as_ref()
            .ok_or_else(|| std::io::Error::other("joiner node did not start S3 server"))?;

        wait_realm_nodes(
            &[seed.context.as_ref(), joiner.context.as_ref()],
            &seed.realm_id,
            2,
        )
        .await?;

        let seed_token = create_bearer_token(
            seed.context.as_ref(),
            seed.user_id,
            seed.realm_id,
            seed.capabilities.clone(),
        )
        .await?;

        let group = create_group_http(&seed.base_url, &seed_token, group_name).await?;
        wait_group_member(&joiner.base_url, &seed_token, &group.group_id).await?;

        let seed_credentials =
            create_s3_credentials(&seed.base_url, &seed_token, &group.group_id).await?;
        let joiner_credentials =
            create_s3_credentials(&joiner.base_url, &seed_token, &group.group_id).await?;

        let seed_client = s3_client(seed_s3, &seed_credentials);
        let joiner_client = s3_client(joiner_s3, &joiner_credentials);

        Ok(Self {
            seed,
            joiner,
            seed_token,
            group_id: group.group_id,
            seed_client,
            joiner_client,
        })
    }

    fn destination_arn(&self, bucket: &str) -> String {
        bucket_arn(&self.seed.realm_id, self.joiner.config.node_id, bucket)
    }

    async fn create_seed_client(
        &self,
        path_restrictions: Vec<CreatePathRestriction>,
    ) -> TestResult<S3Client> {
        let seed_s3 = self
            .seed
            .s3
            .as_ref()
            .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
        let credentials = create_restricted_credentials(
            &self.seed.base_url,
            &self.seed_token,
            &self.group_id,
            Some(path_restrictions),
        )
        .await?;
        Ok(s3_client(seed_s3, &credentials))
    }

    async fn create_buckets(&self, bucket: &str, create_destination: bool) -> TestResult<()> {
        self.seed_client
            .create_bucket()
            .bucket(bucket)
            .send()
            .await?;
        if create_destination {
            self.joiner_client
                .create_bucket()
                .bucket(bucket)
                .send()
                .await?;
        }
        Ok(())
    }

    async fn create_bucket_pair(&self, source: &str, target: &str) -> TestResult<()> {
        self.seed_client
            .create_bucket()
            .bucket(source)
            .send()
            .await?;
        self.joiner_client
            .create_bucket()
            .bucket(target)
            .send()
            .await?;
        Ok(())
    }

    /// A 502 means the target did not store its mirror and nothing was created; the route
    /// documents it as retryable, so a slow or briefly unreachable target is asked again.
    async fn post_sync(
        &self,
        base_url: &str,
        bearer_token: &str,
        request: CreateSyncRequest,
    ) -> TestResult<SyncRelationshipResponse> {
        let answer = std::sync::Mutex::new(None);
        let waited = wait_until("sync relationship creation", shared::WAIT_CAP, || async {
            let response = reqwest::Client::new()
                .post(format!("{base_url}/api/v1/data/sync/relationships"))
                .bearer_auth(bearer_token)
                .json(&request)
                .send()
                .await;
            let Ok(response) = response else {
                return false;
            };
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            let retry = status == StatusCode::BAD_GATEWAY;
            *answer.lock().expect("sync answer lock") = Some((status, body));
            !retry
        })
        .await;
        // A lasting 502 is reported with its reason rather than as a bare timeout.
        let Some((status, body)) = answer.into_inner().expect("sync answer lock") else {
            let missing =
                || std::io::Error::other("sync relationship creation had no answer").into();
            return Err(waited.err().unwrap_or_else(missing));
        };
        if status != StatusCode::CREATED {
            return Err(std::io::Error::other(format!(
                "sync relationship creation returned {status}: {body}"
            ))
            .into());
        }
        Ok(serde_json::from_str(&body)?)
    }

    async fn get_sync(
        &self,
        base_url: &str,
        bearer_token: &str,
        relationship_id: &str,
    ) -> TestResult<SyncDetailResponse> {
        let response = reqwest::Client::new()
            .get(format!(
                "{base_url}/api/v1/data/sync/relationships/{relationship_id}"
            ))
            .bearer_auth(bearer_token)
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        if status != StatusCode::OK {
            return Err(std::io::Error::other(format!(
                "sync relationship status returned {status}: {body}"
            ))
            .into());
        }
        Ok(serde_json::from_str(&body)?)
    }

    async fn add_member(&self, user_id: UserId) -> TestResult<String> {
        let member_token = create_bearer_token(
            self.seed.context.as_ref(),
            user_id,
            self.seed.realm_id,
            self.seed.capabilities.clone(),
        )
        .await?;
        let response = reqwest::Client::new()
            .post(format!(
                "{}/api/v1/access/groups/{}/members",
                self.seed.base_url, self.group_id
            ))
            .bearer_auth(&self.seed_token)
            .json(&AddMemberRequest {
                user_id: user_id.to_string(),
                role_ids: None,
            })
            .send()
            .await?;
        if response.status() != StatusCode::CREATED {
            return Err(std::io::Error::other(format!(
                "adding sync creator returned {}",
                response.status()
            ))
            .into());
        }

        // A joiner mid-expansion applies the member update behind the queued
        // transition events, so this liveness wait uses the standard cap.
        wait_until(
            "sync creator membership convergence",
            shared::WAIT_CAP,
            || {
                let base_url = self.joiner.base_url.clone();
                let group_id = self.group_id.clone();
                let member_token = member_token.clone();
                async move {
                    reqwest::Client::new()
                        .get(format!(
                            "{base_url}/api/v1/access/groups/{group_id}/members"
                        ))
                        .bearer_auth(member_token)
                        .send()
                        .await
                        .is_ok_and(|response| response.status() == StatusCode::OK)
                }
            },
        )
        .await?;
        Ok(member_token)
    }

    async fn remove_member(&self, user_id: UserId) -> TestResult<()> {
        let response = reqwest::Client::new()
            .delete(format!(
                "{}/api/v1/access/groups/{}/members/{user_id}",
                self.seed.base_url, self.group_id
            ))
            .bearer_auth(&self.seed_token)
            .send()
            .await?;
        if response.status() != StatusCode::NO_CONTENT {
            return Err(std::io::Error::other(format!(
                "removing sync creator returned {}",
                response.status()
            ))
            .into());
        }
        Ok(())
    }

    async fn configure_replication(
        &self,
        bucket: &str,
        rule_id: &str,
        replicate_delete_markers: bool,
    ) -> TestResult<()> {
        let replication_configuration = build_replication_configuration(
            self.destination_arn(bucket),
            rule_id,
            replicate_delete_markers,
        )?;
        self.seed_client
            .put_bucket_replication()
            .bucket(bucket)
            .replication_configuration(replication_configuration)
            .send()
            .await?;
        Ok(())
    }

    async fn assert_replication_destination(
        &self,
        bucket: &str,
        expected_destination_arn: &str,
    ) -> TestResult<()> {
        let replication = self
            .seed_client
            .get_bucket_replication()
            .bucket(bucket)
            .send()
            .await?;
        let replication = replication.replication_configuration().ok_or_else(|| {
            std::io::Error::other("missing replication configuration in response")
        })?;
        let rule = replication
            .rules()
            .first()
            .ok_or_else(|| std::io::Error::other("missing replication rule in response"))?;
        let rule_destination = rule
            .destination()
            .map(|destination| destination.bucket())
            .ok_or_else(|| std::io::Error::other("missing replication destination bucket ARN"))?;
        assert_eq!(rule_destination, expected_destination_arn);
        Ok(())
    }

    async fn wait_for_object(&self, bucket: &str, key: &str) -> TestResult<()> {
        wait_until("replicated object availability", shared::WAIT_CAP, || {
            let joiner_client = self.joiner_client.clone();
            let bucket = bucket.to_string();
            let key = key.to_string();
            async move {
                joiner_client
                    .head_object()
                    .bucket(bucket)
                    .key(key)
                    .send()
                    .await
                    .is_ok()
            }
        })
        .await
    }

    async fn wait_seed_object(&self, bucket: &str, key: &str, body: &[u8]) -> TestResult<()> {
        wait_for_body(
            &self.seed_client,
            "source object contents",
            bucket,
            key,
            body,
        )
        .await
    }

    async fn assert_object_matches(&self, bucket: &str, key: &str, body: &[u8]) -> TestResult<()> {
        wait_for_body(
            &self.joiner_client,
            "replicated object contents",
            bucket,
            key,
            body,
        )
        .await
    }

    /// Checks once that the object is absent on the joiner. Call it after
    /// [`Self::wait_replication_drained`] past a known boundary, so no copy can still come.
    async fn assert_object_absent(&self, bucket: &str, key: &str) -> TestResult<()> {
        let head_result = self
            .joiner_client
            .head_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await;
        assert_eq!(
            error_status(&head_result),
            Some(404),
            "the object must be absent on the joiner, not merely forbidden"
        );
        Ok(())
    }

    /// Waits until both nodes hold no replication obligation or job, so every source change
    /// made before a replicated boundary object has been processed.
    async fn wait_replication_drained(&self) -> TestResult<()> {
        let (seed, joiner) = (self.seed.context.as_ref(), self.joiner.context.as_ref());
        wait_until("replication queue drain", shared::WAIT_CAP, || async {
            keyspace_empty(seed, REPLICATION_OBLIGATION_KEYSPACE).await
                && keyspace_empty(joiner, REPLICATION_OBLIGATION_KEYSPACE).await
                && keyspace_empty(seed, REPLICATION_JOB_KEYSPACE).await
                && keyspace_empty(joiner, REPLICATION_JOB_KEYSPACE).await
        })
        .await
    }

    /// Keeps `target` on a node in step with `source` on the node behind `base_url`.
    async fn sync_buckets(
        &self,
        (base_url, source): (&str, &str),
        (node_id, target): (NodeId, &str),
        mode: ApiSyncMode,
    ) -> TestResult<SyncRelationshipResponse> {
        let request = CreateSyncRequest {
            source: SyncSourceRequest {
                bucket: source.to_string(),
                prefix: None,
            },
            target: SyncTargetRequest {
                node_id: node_id.to_string(),
                bucket: target.to_string(),
                prefix: None,
            },
            mode,
            reference_handling: ApiReferenceHandling::Materialize,
            replicate_deletes: false,
            plaintext: false,
        };
        self.post_sync(base_url, &self.seed_token, request).await
    }

    /// Creates `bucket` on both nodes and keeps the joiner's in step with the seed's.
    async fn sync_pair(&self, bucket: &str) -> TestResult<SyncRelationshipResponse> {
        self.create_buckets(bucket, true).await?;
        let source = (self.seed.base_url.as_str(), bucket);
        let target = (self.joiner.config.node_id, bucket);
        self.sync_buckets(source, target, ApiSyncMode::Continuous)
            .await
    }

    /// Sends a JSON request to a node and answers the status with the body.
    async fn call(
        &self,
        method: reqwest::Method,
        url: String,
        body: Option<Value>,
    ) -> TestResult<(StatusCode, Value)> {
        let request = reqwest::Client::new()
            .request(method, url)
            .bearer_auth(&self.seed_token);
        let request = match &body {
            Some(body) => request.json(body),
            None => request,
        };
        let response = request.send().await?;
        let status = response.status();
        let text = response.text().await?;
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok((status, body))
    }

    /// Makes a continuous sync and delivers what its source holds already, which only a run does.
    async fn sync_existing(&self, source: (&str, &str), target: (NodeId, &str)) -> TestResult<()> {
        let sync = self
            .sync_buckets(source, target, ApiSyncMode::Continuous)
            .await?;
        let url = format!(
            "{}/api/v1/data/sync/relationships/{}/run",
            source.0, sync.id
        );
        let (status, answer) = self.call(reqwest::Method::POST, url, None).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
        self.wait_replication_drained().await
    }

    /// Ends a sync from the seed to the joiner, so nothing is delivered until it is made again.
    async fn end_sync(&self, sync: &SyncRelationshipResponse, target: &str) -> TestResult<()> {
        let base_url = &self.seed.base_url;
        let url = format!("{base_url}/api/v1/data/sync/relationships/{}", sync.id);
        let (status, answer) = self.call(reqwest::Method::DELETE, url, None).await?;
        assert_eq!(status, StatusCode::NO_CONTENT, "{answer}");
        let context = self.joiner.context.as_ref();
        let mirror = sync_relationship_key(target, sync.id.parse()?);
        wait_until("incoming mirror removal", shared::WAIT_CAP, || async {
            let row = stored_row(context, RELATIONSHIP_IN_KEYSPACE, mirror.clone()).await;
            row.is_none()
        })
        .await
    }

    /// Joins a third node and answers it with a client of its S3 server. Only the seed knows the
    /// addresses of both joined nodes, so it is the one in the middle.
    async fn add_node(&self) -> TestResult<(JoinerNode, S3Client)> {
        let mode = aruna_core::onboarding::OnboardingMode::Server;
        let secret = create_onboarding_secret(&self.seed, mode).await?;
        let node = spawn_complete_joiner(&self.seed, secret).await?;
        wait_realm_nodes(&self.contexts(&node), &self.seed.realm_id, 3).await?;
        wait_group_member(&node.base_url, &self.seed_token, &self.group_id).await?;
        let credentials =
            create_s3_credentials(&node.base_url, &self.seed_token, &self.group_id).await?;
        let endpoint = node.s3.as_ref();
        let endpoint = endpoint.ok_or_else(|| std::io::Error::other("no S3 server"))?;
        let client = s3_client(endpoint, &credentials);
        Ok((node, client))
    }

    fn contexts<'a>(&'a self, node: &'a JoinerNode) -> [&'a DriverContext; 3] {
        [&self.seed.context, &self.joiner.context, &node.context].map(|context| context.as_ref())
    }

    /// Sets the storage rules of one file on the node behind `base_url`.
    async fn set_rules(&self, base_url: &str, (bucket, key): (&str, &str)) -> TestResult<()> {
        let url = format!("{base_url}/api/v1/data/buckets/{bucket}/placement/objects");
        let read = format!("{url}?key={key}");
        let (status, head) = self.call(reqwest::Method::GET, read, None).await?;
        assert_eq!(status, StatusCode::OK, "{head}");
        let body = json!({
            "key": key,
            "mutation_id": Ulid::generate().to_string(),
            "expected_version_id": head["version_id"],
            "expected_generation": head["generation"],
            "policies": [],
        });
        let (status, answer) = self.call(reqwest::Method::POST, url, Some(body)).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["outcome"], "minted", "{answer}");
        Ok(())
    }

    async fn shutdown(self) {
        shutdown_pair(self.joiner, self.seed).await;
    }
}

/// Uploads `text` and answers the id of its version.
async fn put_text(client: &S3Client, bucket: &str, key: &str, text: &str) -> TestResult<String> {
    let put = client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(text.as_bytes().to_vec()))
        .send()
        .await?;
    let version_id = put.version_id().map(ToOwned::to_owned);
    Ok(version_id.ok_or_else(|| std::io::Error::other("put did not return a version id"))?)
}

/// What a reader gets for the key, or for one of its versions.
async fn read_text(
    client: &S3Client,
    bucket: &str,
    key: &str,
    version_id: Option<String>,
) -> TestResult<String> {
    let object = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id)
        .send()
        .await?;
    let bytes = object.body.collect().await?.into_bytes();
    Ok(String::from_utf8(bytes.to_vec())?)
}

async fn version_ids(client: &S3Client, bucket: &str, key: &str) -> TestResult<Vec<String>> {
    let listed = client
        .list_object_versions()
        .bucket(bucket)
        .prefix(key)
        .send()
        .await?;
    let versions = listed.versions().iter();
    let versions = versions.filter(|version| version.key() == Some(key));
    Ok(versions
        .filter_map(|version| version.version_id().map(ToOwned::to_owned))
        .collect())
}

/// Removes every version of the key, so nothing of it is left on the node.
async fn remove_versions(client: &S3Client, bucket: &str, key: &str) -> TestResult<()> {
    for version_id in version_ids(client, bucket, key).await? {
        let delete = client.delete_object().bucket(bucket).key(key);
        delete.version_id(version_id).send().await?;
    }
    assert!(version_ids(client, bucket, key).await?.is_empty());
    Ok(())
}

/// Checks what the key shows and that exactly the texts `kept` can be read as its versions.
async fn assert_versions(
    client: &S3Client,
    (bucket, key): (&str, &str),
    shown: &str,
    kept: &[&str],
) -> TestResult<()> {
    let mut texts = BTreeSet::new();
    for version_id in version_ids(client, bucket, key).await? {
        texts.insert(read_text(client, bucket, key, Some(version_id)).await?);
    }
    let kept: BTreeSet<String> = kept.iter().map(|text| text.to_string()).collect();
    assert_eq!(texts, kept, "versions of {bucket}/{key}");
    let current = read_text(client, bucket, key, None).await?;
    assert_eq!(current, shown, "current version of {bucket}/{key}");
    Ok(())
}

async fn stored_row(
    context: &DriverContext,
    key_space: &'static str,
    key: Vec<u8>,
) -> Option<Vec<u8>> {
    let read = StorageEffect::Read {
        key_space,
        key: key.into(),
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.map(|value| value.to_vec()),
        _ => None,
    }
}

async fn store_row(context: &DriverContext, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let write = StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    let written = context.storage_handle.send_storage_effect(write).await;
    assert!(matches!(
        written,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

/// Gives the head and its version the form of rows from before the update: `count` writes of the
/// head and no count in the version. A migration keeps the sender, other old rows have none.
async fn age_copy(
    context: &DriverContext,
    (bucket, key): (&str, &str),
    count: u64,
    sender: bool,
) -> TestResult<()> {
    let missing = || std::io::Error::other("the copy is not stored");
    let head_key = BlobHeadKey::new(bucket, key).to_bytes()?;
    let head = stored_row(context, BLOB_HEAD_KEYSPACE, head_key.clone()).await;
    let head = CurrentVersionPointer::from_bytes(&head.ok_or_else(missing)?)?;
    let version_key = VersionKey::new(bucket, key, head.version_id).to_bytes()?;
    let version = stored_row(context, BLOB_VERSIONS_KEYSPACE, version_key.clone()).await;
    let mut version = BlobVersion::from_bytes(&version.ok_or_else(missing)?)?;
    version.published_by = version.published_by.filter(|_| sender);
    version.hop = None;
    let version = version.with_generation(0).to_bytes()?;
    let aged = CurrentVersionPointer::new_with_generation(head.version_id, count);
    let aged = aged.with_life(head.life_id).to_bytes()?;
    store_row(context, BLOB_HEAD_KEYSPACE, head_key, aged).await;
    store_row(context, BLOB_VERSIONS_KEYSPACE, version_key, version).await;
    Ok(())
}

async fn wait_versions(client: &S3Client, bucket: &str, key: &str, count: usize) -> TestResult<()> {
    wait_until("versions of the key", shared::WAIT_CAP, || async {
        let ids = version_ids(client, bucket, key).await;
        ids.is_ok_and(|ids| ids.len() == count)
    })
    .await
}

/// Waits until none of the nodes owes another one a version.
async fn wait_queues_empty(contexts: &[&DriverContext]) -> TestResult<()> {
    wait_until("replication queue drain", shared::WAIT_CAP, || async {
        for context in contexts {
            for space in [REPLICATION_OBLIGATION_KEYSPACE, REPLICATION_JOB_KEYSPACE] {
                if !keyspace_empty(context, space).await {
                    return false;
                }
            }
        }
        true
    })
    .await
}

async fn wait_for_body(
    client: &S3Client,
    description: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
) -> TestResult<()> {
    let expected = body.to_vec();
    wait_until(description, shared::WAIT_CAP, || {
        let client = client.clone();
        let bucket = bucket.to_string();
        let key = key.to_string();
        let expected = expected.clone();
        async move {
            let Ok(head) = client.head_object().bucket(&bucket).key(&key).send().await else {
                return false;
            };
            if head.content_length() != Some(expected.len() as i64) {
                return false;
            }
            let Ok(output) = client.get_object().bucket(bucket).key(key).send().await else {
                return false;
            };
            output
                .body
                .collect()
                .await
                .is_ok_and(|bytes| bytes.into_bytes().as_ref() == expected.as_slice())
        }
    })
    .await
}

async fn keyspace_empty(context: &DriverContext, keyspace: &'static str) -> bool {
    matches!(
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Iter {
                key_space: keyspace,
                prefix: None,
                start: None,
                limit: 1,
                txn_id: None,
            })
            .await,
        Event::Storage(StorageEvent::IterResult { values, .. }) if values.is_empty()
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn continuous_remaps_prefix() -> TestResult<()> {
    let harness = ReplicationHarness::new("continuous-remap-group").await?;

    let result = async {
        let source_bucket = "continuous-remap-source";
        let target_bucket = "continuous-remap-target";
        let source_key = "selected/nested/object.txt";
        let target_key = "replica/nested/object.txt";
        let excluded_key = "other/not-replicated.txt";
        let excluded_target = "replica/other/not-replicated.txt";
        let body = b"continuous prefix remapping".to_vec();

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: Some("selected/".to_string()),
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target_bucket.to_string(),
                        prefix: Some("replica/".to_string()),
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;
        let source_arn =
            aruna_core::structs::storage::replication::ArunaArn::parse(&relationship.source)?;
        let target_arn =
            aruna_core::structs::storage::replication::ArunaArn::parse(&relationship.target)?;
        assert_eq!(source_arn.bucket(), Some(source_bucket));
        assert_eq!(source_arn.key_prefix(), Some("selected/"));
        assert_eq!(target_arn.bucket(), Some(target_bucket));
        assert_eq!(target_arn.key_prefix(), Some("replica/"));

        let put_output = harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(source_key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let source_version_id = put_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source put did not return version id"))?
            .to_string();
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(excluded_key)
            .body(ByteStream::from_static(b"must stay on source"))
            .send()
            .await?;
        // A selected write after the excluded one: once it is copied and the queues are empty,
        // the excluded write has been processed too.
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key("selected/boundary.txt")
            .body(ByteStream::from_static(b"boundary"))
            .send()
            .await?;

        harness.wait_for_object(target_bucket, target_key).await?;
        harness
            .assert_object_matches(target_bucket, target_key, &body)
            .await?;
        harness
            .wait_for_object(target_bucket, "replica/boundary.txt")
            .await?;
        harness.wait_replication_drained().await?;
        for key in [source_key, excluded_key, excluded_target] {
            harness.assert_object_absent(target_bucket, key).await?;
        }

        let delete_output = harness
            .seed_client
            .delete_object()
            .bucket(source_bucket)
            .key(source_key)
            .send()
            .await?;
        assert_eq!(delete_output.delete_marker(), Some(true));
        let delete_version_id = delete_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source delete did not return version id"))?
            .to_string();

        wait_until(
            "remapped delete marker visibility",
            shared::WAIT_CAP,
            || {
                let joiner_client = harness.joiner_client.clone();
                async move {
                    joiner_client
                        .head_object()
                        .bucket(target_bucket)
                        .key(target_key)
                        .send()
                        .await
                        .is_err()
                }
            },
        )
        .await?;

        let marker_get = harness
            .joiner_client
            .get_object()
            .bucket(target_bucket)
            .key(target_key)
            .version_id(delete_version_id)
            .send()
            .await;
        assert_eq!(error_code(&marker_get).as_deref(), Some("MethodNotAllowed"));

        let prior_version = harness
            .joiner_client
            .get_object()
            .bucket(target_bucket)
            .key(target_key)
            .version_id(source_version_id)
            .send()
            .await?;
        let prior_bytes = prior_version.body.collect().await?.into_bytes().to_vec();
        assert_eq!(prior_bytes, body);
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn once_syncs_prefix() -> TestResult<()> {
    let harness = ReplicationHarness::new("once-prefix-group").await?;

    let result = async {
        let source_bucket = "once-prefix-source";
        let target_bucket = "once-prefix-target";
        let source_key = "selected/archive.bin";
        let target_key = "snapshot/archive.bin";
        let excluded_key = "other/not-selected.bin";
        let excluded_target = "snapshot/other/not-selected.bin";
        let body = b"pre-existing once sync".to_vec();

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(source_key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(excluded_key)
            .body(ByteStream::from_static(b"must not be copied"))
            .send()
            .await?;

        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: Some("selected/".to_string()),
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target_bucket.to_string(),
                        prefix: Some("snapshot/".to_string()),
                    },
                    mode: ApiSyncMode::Once,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: false,
                    plaintext: false,
                },
            )
            .await?;
        assert_eq!(relationship.mode, ApiSyncMode::Once);

        harness.wait_for_object(target_bucket, target_key).await?;
        harness
            .assert_object_matches(target_bucket, target_key, &body)
            .await?;
        // The once sync has copied everything it selects once its job is gone.
        harness.wait_replication_drained().await?;
        for key in [source_key, excluded_key, excluded_target] {
            harness.assert_object_absent(target_bucket, key).await?;
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn reference_syncs_lazily() -> TestResult<()> {
    async fn read_value(
        context: &DriverContext,
        keyspace: &'static str,
        key: Vec<u8>,
    ) -> TestResult<Option<Vec<u8>>> {
        match context
            .storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: keyspace,
                key: key.into(),
                txn_id: None,
            })
            .await
        {
            Event::Storage(StorageEvent::ReadResult { value, .. }) => {
                Ok(value.map(|value| value.as_ref().to_vec()))
            }
            event => Err(std::io::Error::other(format!(
                "unexpected storage read event: {event:?}"
            ))
            .into()),
        }
    }

    async fn read_usage(context: &DriverContext) -> TestResult<UsageCounters> {
        let Event::Storage(StorageEvent::IterResult { values, .. }) = context
            .storage_handle
            .send_storage_effect(StorageEffect::Iter {
                key_space: USAGE_STATS_KEYSPACE,
                prefix: None,
                start: None,
                limit: 4096,
                txn_id: None,
            })
            .await
        else {
            return Err(std::io::Error::other("unexpected usage iteration event").into());
        };
        let mut usage = UsageCounters::default();
        for (key, value) in values {
            if key.as_ref().starts_with(b"global/") {
                usage.add(&UsageCounters::from_bytes(value.as_ref())?)?;
            }
        }
        Ok(usage)
    }

    let harness = ReplicationHarness::new("reference-sync-group").await?;

    let result = async {
        let source_bucket = "reference-sync-source";
        let target_bucket = "reference-sync-target";
        let key = "archive/large-object.bin";
        let body = vec![0x5au8; 512 * 1024];

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        let initial_usage = read_usage(harness.joiner.context.as_ref()).await?;
        assert_eq!(initial_usage.stored_blobs, 0);
        assert_eq!(initial_usage.stored_bytes, 0);
        assert_eq!(initial_usage.logical_bytes, 0);

        let put_output = harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let source_version_id = put_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source put did not return version id"))?
            .parse::<Ulid>()?;
        let source_version = read_value(
            harness.seed.context.as_ref(),
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new(source_bucket, key, source_version_id).to_bytes()?,
        )
        .await?
        .ok_or_else(|| std::io::Error::other("missing source version record"))?;
        let source_hash = BlobVersion::from_bytes(&source_version)?
            .blob_hash()
            .copied()
            .ok_or_else(|| std::io::Error::other("source version is not materialized"))?;

        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: None,
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target_bucket.to_string(),
                        prefix: None,
                    },
                    mode: ApiSyncMode::Reference,
                    reference_handling: ApiReferenceHandling::Preserve,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;
        assert_eq!(relationship.mode, ApiSyncMode::Reference);

        harness.wait_for_object(target_bucket, key).await?;
        let target_version = read_value(
            harness.joiner.context.as_ref(),
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new(target_bucket, key, source_version_id).to_bytes()?,
        )
        .await?
        .ok_or_else(|| std::io::Error::other("missing target reference version"))?;
        let target_version = BlobVersion::from_bytes(&target_version)?;
        let BlobVersionState::Reference { source, .. } = &target_version.state else {
            return Err(std::io::Error::other("target version is not a reference").into());
        };
        assert_eq!(source.strategy, StagingStrategy::Reference);
        assert_eq!(source.connector_id, None);
        assert_eq!(source.descriptor.kind, SourceConnectorKind::ArunaNative);
        assert_eq!(
            source.descriptor.origin_node_id,
            Some(harness.seed.net.node_id())
        );
        assert_eq!(
            source.descriptor.source_path,
            format!("{source_bucket}/{key}")
        );
        assert!(
            read_value(
                harness.joiner.context.as_ref(),
                BLOB_LOCATIONS_KEYSPACE,
                BlobLocationKey::new(source_hash, EncodingClass::Raw, BackendRef::node_default())
                    .to_bytes(),
            )
            .await?
            .is_none()
        );

        harness
            .assert_object_matches(target_bucket, key, &body)
            .await?;
        assert!(
            read_value(
                harness.joiner.context.as_ref(),
                BLOB_LOCATIONS_KEYSPACE,
                BlobLocationKey::new(source_hash, EncodingClass::Raw, BackendRef::node_default())
                    .to_bytes(),
            )
            .await?
            .is_none()
        );
        let reference_usage = read_usage(harness.joiner.context.as_ref()).await?;
        assert_eq!(reference_usage.stored_blobs, 0);
        assert_eq!(reference_usage.stored_bytes, 0);
        assert_eq!(reference_usage.logical_bytes, 0);
        assert_eq!(reference_usage.referenced_bytes, body.len() as u64);

        let delete_output = harness
            .seed_client
            .delete_object()
            .bucket(source_bucket)
            .key(key)
            .send()
            .await?;
        assert_eq!(delete_output.delete_marker(), Some(true));
        let delete_version_id = delete_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source delete did not return version id"))?
            .parse::<Ulid>()?;
        wait_until("reference delete marker", shared::WAIT_CAP, || {
            let context = harness.joiner.context.clone();
            async move {
                read_value(
                    context.as_ref(),
                    BLOB_VERSIONS_KEYSPACE,
                    VersionKey::new(target_bucket, key, delete_version_id)
                        .to_bytes()
                        .unwrap(),
                )
                .await
                .ok()
                .flatten()
                .and_then(|bytes| BlobVersion::from_bytes(&bytes).ok())
                .is_some_and(|version| version.is_deleted())
            }
        })
        .await?;

        let target_head = harness
            .joiner_client
            .head_object()
            .bucket(target_bucket)
            .key(key)
            .send()
            .await;
        assert!(target_head.is_err());
        let delete_version = read_value(
            harness.joiner.context.as_ref(),
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new(target_bucket, key, delete_version_id).to_bytes()?,
        )
        .await?
        .ok_or_else(|| std::io::Error::other("missing target delete marker"))?;
        assert!(BlobVersion::from_bytes(&delete_version)?.is_deleted());

        // Deleting the relationship must keep already synchronized reference
        // objects on the target readable via a detached serving stub.
        let retained_key = "archive/retained-object.bin";
        let retained_body = vec![0xa5u8; 256 * 1024];
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(retained_key)
            .body(ByteStream::from(retained_body.clone()))
            .send()
            .await?;
        harness.wait_for_object(target_bucket, retained_key).await?;

        let delete_response = reqwest::Client::new()
            .delete(format!(
                "{}/api/v1/data/sync/relationships/{}",
                harness.seed.base_url, relationship.id
            ))
            .bearer_auth(&harness.seed_token)
            .send()
            .await?;
        assert_eq!(delete_response.status(), StatusCode::NO_CONTENT);

        let relationship_id = relationship.id.parse::<Ulid>()?;
        let stub = read_value(
            harness.seed.context.as_ref(),
            RELATIONSHIP_OUT_KEYSPACE,
            sync_relationship_key(source_bucket, relationship_id),
        )
        .await?
        .ok_or_else(|| std::io::Error::other("missing detached serving stub"))?;
        assert_eq!(
            SyncRelationship::from_bytes(&stub)?.state,
            SyncState::Detached
        );
        wait_until("incoming mirror removal", shared::WAIT_CAP, || {
            let context = harness.joiner.context.clone();
            async move {
                read_value(
                    context.as_ref(),
                    RELATIONSHIP_IN_KEYSPACE,
                    sync_relationship_key(target_bucket, relationship_id),
                )
                .await
                .is_ok_and(|value| value.is_none())
            }
        })
        .await?;
        let status_after_delete = reqwest::Client::new()
            .get(format!(
                "{}/api/v1/data/sync/relationships/{}",
                harness.seed.base_url, relationship.id
            ))
            .bearer_auth(&harness.seed_token)
            .send()
            .await?;
        assert_eq!(status_after_delete.status(), StatusCode::NOT_FOUND);

        harness
            .assert_object_matches(target_bucket, retained_key, &retained_body)
            .await?;
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn quota_surfaces_failure() -> TestResult<()> {
    let harness = ReplicationHarness::new("quota-failure-group").await?;

    let result = async {
        let source_bucket = "quota-failure-source";
        let target_bucket = "quota-failure-target";
        let key = "large/object.bin";
        let body = b"larger than the target quota".to_vec();

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(body))
            .send()
            .await?;

        let quota = RealmQuotaConfig {
            default_quota_bytes: None,
            grace_factor_percent: 100,
            warn_threshold_percent: 85,
            group_overrides: vec![RealmQuotaOverride {
                group_id: harness.group_id.clone(),
                quota_bytes: Some(1),
                grace_factor_percent: Some(100),
                count_replicas: None,
            }],
            groups_per_user: Some(3),
            group_cap_overrides: Vec::new(),
            devices_per_user: None,
            device_request_rate: None,
            device_concurrent_pulls: None,
            count_replicas: false,
        };
        let quota_response = reqwest::Client::new()
            .put(format!(
                "{}/api/v1/system/realm/quota",
                harness.seed.base_url
            ))
            .bearer_auth(&harness.seed_token)
            .json(&quota)
            .send()
            .await?;
        assert_eq!(quota_response.status(), StatusCode::OK);
        wait_until(
            "quota configuration convergence",
            shared::WAIT_CAP,
            || async {
                let Ok(response) = reqwest::Client::new()
                    .get(format!("{}/api/v1/system/realm", harness.joiner.base_url))
                    .bearer_auth(&harness.seed_token)
                    .send()
                    .await
                else {
                    return false;
                };
                response
                    .json::<RealmInfoResponse>()
                    .await
                    .is_ok_and(|info| info.quota.as_ref() == Some(&quota))
            },
        )
        .await?;

        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: None,
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target_bucket.to_string(),
                        prefix: None,
                    },
                    mode: ApiSyncMode::Once,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: false,
                    plaintext: false,
                },
            )
            .await?;

        wait_until(
            "quota failure relationship status",
            shared::WAIT_CAP,
            || {
                let harness = &harness;
                let relationship_id = relationship.id.clone();
                async move {
                    harness
                        .get_sync(
                            &harness.seed.base_url,
                            &harness.seed_token,
                            &relationship_id,
                        )
                        .await
                        .is_ok_and(|detail| {
                            detail
                                .last_error
                                .as_deref()
                                .is_some_and(|error| error.contains("quota"))
                        })
                }
            },
        )
        .await?;
        let detail = harness
            .get_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                &relationship.id,
            )
            .await?;
        assert!(detail.pending_jobs > 0);
        assert!(
            detail
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains("quota"))
        );
        let target_head = harness
            .joiner_client
            .head_object()
            .bucket(target_bucket)
            .key(key)
            .send()
            .await;
        assert!(target_head.is_err());
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn permission_rechecks_creator() -> TestResult<()> {
    let harness = ReplicationHarness::new("permission-recheck-group").await?;

    let result = async {
        let source_bucket = "permission-recheck-source";
        let target_bucket = "permission-recheck-target";
        let key = "after-removal/object.txt";
        let creator_id = UserId::local(ulid::Ulid::generate(), harness.seed.realm_id);

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        let creator_token = harness.add_member(creator_id).await?;
        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &creator_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: None,
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target_bucket.to_string(),
                        prefix: None,
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;

        harness.remove_member(creator_id).await?;
        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from_static(b"must be rejected at drain"))
            .send()
            .await?;

        wait_until(
            "creator permission failure status",
            shared::WAIT_CAP,
            || {
                let harness = &harness;
                let relationship_id = relationship.id.clone();
                let creator_token = creator_token.clone();
                async move {
                    harness
                        .get_sync(&harness.seed.base_url, &creator_token, &relationship_id)
                        .await
                        .is_ok_and(|detail| {
                            detail.relationship.state == "failed"
                                && detail.pending_jobs == 0
                                && detail
                                    .last_error
                                    .as_deref()
                                    .is_some_and(|error| error.contains("access_denied"))
                        })
                }
            },
        )
        .await?;
        let detail = harness
            .get_sync(&harness.seed.base_url, &creator_token, &relationship.id)
            .await?;
        assert_eq!(detail.relationship.state, "failed");
        assert_eq!(
            detail.relationship.failure_reason.as_deref(),
            Some("access_denied")
        );
        assert_eq!(detail.pending_jobs, 0);
        let target_head = harness
            .joiner_client
            .head_object()
            .bucket(target_bucket)
            .key(key)
            .send()
            .await;
        assert!(target_head.is_err());
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

// A member links files into another bucket and leaves. The links are refused then, and somebody else
// who may read the source makes the same sync again. The files keep their versions.
#[tokio::test(flavor = "multi_thread")]
async fn abandoned_links_return() -> TestResult<()> {
    let harness = ReplicationHarness::new("abandoned-links-group").await?;

    let result = async {
        let (source_bucket, target_bucket) = ("abandoned-links-source", "abandoned-links-target");
        let (key, body) = ("archive/linked.bin", b"read through the sync".to_vec());
        let creator_id = UserId::local(Ulid::generate(), harness.seed.realm_id);
        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        let creator_token = harness.add_member(creator_id).await?;
        let put = harness.seed_client.put_object();
        let put = put.bucket(source_bucket).key(key);
        put.body(ByteStream::from(body.clone())).send().await?;
        let create = async |token: &str| {
            let request = CreateSyncRequest {
                source: SyncSourceRequest {
                    bucket: source_bucket.to_string(),
                    prefix: None,
                },
                target: SyncTargetRequest {
                    node_id: harness.joiner.config.node_id.to_string(),
                    bucket: target_bucket.to_string(),
                    prefix: None,
                },
                mode: ApiSyncMode::Reference,
                reference_handling: ApiReferenceHandling::Preserve,
                replicate_deletes: true,
                plaintext: false,
            };
            harness
                .post_sync(&harness.seed.base_url, token, request)
                .await
        };
        let read = async || {
            let get = harness.joiner_client.get_object();
            get.bucket(target_bucket).key(key).send().await
        };

        create(&creator_token).await?;
        harness.wait_for_object(target_bucket, key).await?;
        let version = read().await?.version_id().map(str::to_string);
        assert!(version.is_some());
        let working = create(&harness.seed_token).await;
        assert!(working.is_err(), "a sync that works stays protected");

        harness.remove_member(creator_id).await?;
        let refused = read().await;
        assert_eq!(error_status(&refused), Some(403));
        let error = refused.err();
        let text = (error.as_ref().and_then(|error| error.as_service_error()))
            .and_then(|error| error.message())
            .unwrap_or_default();
        assert!(text.contains("make the same sync again"), "{text}");

        create(&harness.seed_token).await?;
        wait_until("links of the new sync", shared::WAIT_CAP, || async {
            read().await.is_ok()
        })
        .await?;
        let found = read().await?;
        assert_eq!(found.version_id().map(str::to_string), version);
        let bytes = found.body.collect().await?.into_bytes();
        assert_eq!(bytes.as_ref(), body.as_slice());
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

async fn row_exists(
    context: &DriverContext,
    keyspace: &'static str,
    key: Vec<u8>,
) -> TestResult<bool> {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: keyspace,
            key: key.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value.is_some()),
        event => Err(std::io::Error::other(format!("unexpected read event: {event:?}")).into()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn orphan_mirror_rollback() -> TestResult<()> {
    let harness = ReplicationHarness::new("orphan-rollback-group").await?;

    let result = async {
        let source_bucket = "orphan-rollback-source";
        let target_bucket = "orphan-rollback-target";
        let realm_id = harness.seed.realm_id;
        let creator_id = UserId::local(Ulid::generate(), realm_id);
        let seed_net = (harness.seed.context.net_handle.clone())
            .ok_or_else(|| std::io::Error::other("seed node has no net handle"))?;

        harness
            .create_bucket_pair(source_bucket, target_bucket)
            .await?;
        let creator_token = harness.add_member(creator_id).await?;
        seed_net.drop_answer(mirror_created_answer());
        let asked_at = unix_timestamp_millis();
        let response = reqwest::Client::new()
            .post(format!(
                "{}/api/v1/data/sync/relationships",
                harness.seed.base_url
            ))
            .bearer_auth(&creator_token)
            .json(&CreateSyncRequest {
                source: SyncSourceRequest {
                    bucket: source_bucket.to_string(),
                    prefix: None,
                },
                target: SyncTargetRequest {
                    node_id: harness.joiner.config.node_id.to_string(),
                    bucket: target_bucket.to_string(),
                    prefix: None,
                },
                mode: ApiSyncMode::Continuous,
                reference_handling: ApiReferenceHandling::Materialize,
                replicate_deletes: false,
                plaintext: false,
            })
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);

        assert!(keyspace_empty(&harness.seed.context, RELATIONSHIP_OUT_KEYSPACE).await);
        let Event::Storage(StorageEvent::IterResult { values, .. }) = harness
            .seed
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Iter {
                key_space: MIRROR_REPAIR_KEYSPACE,
                prefix: None,
                start: None,
                limit: 2,
                txn_id: None,
            })
            .await
        else {
            return Err(std::io::Error::other("repair keyspace scan failed").into());
        };
        assert_eq!(values.len(), 1);
        let mut record: SyncMirrorRecord = postcard::from_bytes(&values[0].1)?;
        assert_eq!(record.intent, SyncMirrorIntent::Reconcile);
        assert!(!record.rollback);
        let grace_ms = RECONCILE_GRACE.as_millis() as u64;
        assert!(record.due_at_ms >= asked_at + grace_ms);
        assert_eq!(record.relationship.created_by, creator_id);
        assert_eq!(record.relationship.source.bucket(), Some(source_bucket));
        assert_eq!(record.relationship.target.bucket(), Some(target_bucket));
        assert_eq!(
            record.relationship.target.node_id,
            harness.joiner.config.node_id
        );
        let mirror_key = sync_relationship_key(target_bucket, record.relationship.id);
        let repair_key = record.relationship.id.to_bytes().to_vec();
        assert!(
            row_exists(
                &harness.joiner.context,
                RELATIONSHIP_IN_KEYSPACE,
                mirror_key.clone()
            )
            .await?
        );

        harness.remove_member(creator_id).await?;
        let write_path = bucket_permission_path(
            realm_id,
            Ulid::from_string(&harness.group_id)?,
            harness.joiner.config.node_id,
            target_bucket,
        );
        let creator = AuthContext {
            user_id: creator_id,
            realm_id,
            path_restrictions: None,
            session: None,
        };
        wait_until(
            "joiner refuses the creator WRITE",
            shared::WAIT_CAP,
            || async {
                matches!(
                    drive(
                        AuthorizeOperation::new(
                            realm_id,
                            &creator,
                            &write_path,
                            &Permission::WRITE,
                            PolicyRequestExtras::operation("s3.DeleteBucketReplication")
                        ),
                        &harness.joiner.context
                    )
                    .await,
                    Err(AuthorizeError::PermissionDenied)
                )
            },
        )
        .await?;
        assert!(
            row_exists(
                &harness.joiner.context,
                RELATIONSHIP_IN_KEYSPACE,
                mirror_key.clone()
            )
            .await?
        );
        assert!(
            row_exists(
                &harness.seed.context,
                MIRROR_REPAIR_KEYSPACE,
                repair_key.clone()
            )
            .await?
        );

        // The grace passes: the row is due now, and the timer reads it again.
        record.due_at_ms = 0;
        let (key_space, key, value) = repair_entry(record)?;
        let seed = harness.seed.context.as_ref();
        let write = StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        };
        let written = seed.storage_handle.send_storage_effect(write).await;
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
        drive(RestoreTimerOperation::new(), seed).await?;
        wait_until("orphan sync mirror rollback", shared::WAIT_CAP, || async {
            let mirror = row_exists(
                &harness.joiner.context,
                RELATIONSHIP_IN_KEYSPACE,
                mirror_key.clone(),
            )
            .await;
            let repair = row_exists(
                &harness.seed.context,
                MIRROR_REPAIR_KEYSPACE,
                repair_key.clone(),
            )
            .await;
            matches!((mirror, repair), (Ok(false), Ok(false)))
        })
        .await?;
        assert!(keyspace_empty(&harness.seed.context, RELATIONSHIP_OUT_KEYSPACE).await);
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn chain_blocks_cycle() -> TestResult<()> {
    let harness = ReplicationHarness::new("chain-cycle-group").await?;

    let result = async {
        let source_bucket = "chain-cycle-source";
        let relay_bucket = "chain-cycle-relay";
        let sink_bucket = "chain-cycle-sink";
        let source_key = "input/object.txt";
        let relay_key = "relay/object.txt";
        let sink_key = "final/object.txt";
        let body = b"two-hop chained sync".to_vec();

        harness
            .seed_client
            .create_bucket()
            .bucket(source_bucket)
            .send()
            .await?;
        harness
            .joiner_client
            .create_bucket()
            .bucket(relay_bucket)
            .send()
            .await?;
        harness
            .seed_client
            .create_bucket()
            .bucket(sink_bucket)
            .send()
            .await?;

        let chained = harness
            .post_sync(
                &harness.joiner.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: relay_bucket.to_string(),
                        prefix: Some("relay/".to_string()),
                    },
                    target: SyncTargetRequest {
                        node_id: harness.seed.net.node_id().to_string(),
                        bucket: sink_bucket.to_string(),
                        prefix: Some("final/".to_string()),
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;
        let reverse = harness
            .post_sync(
                &harness.joiner.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: relay_bucket.to_string(),
                        prefix: Some("relay/".to_string()),
                    },
                    target: SyncTargetRequest {
                        node_id: harness.seed.net.node_id().to_string(),
                        bucket: source_bucket.to_string(),
                        prefix: Some("input/".to_string()),
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;
        harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source_bucket.to_string(),
                        prefix: Some("input/".to_string()),
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: relay_bucket.to_string(),
                        prefix: Some("relay/".to_string()),
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: true,
                    plaintext: false,
                },
            )
            .await?;

        harness
            .seed_client
            .put_object()
            .bucket(source_bucket)
            .key(source_key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        harness.wait_for_object(relay_bucket, relay_key).await?;
        harness
            .wait_seed_object(sink_bucket, sink_key, &body)
            .await?;

        wait_until(
            "chained replication queue drain",
            shared::WAIT_CAP,
            || async {
                keyspace_empty(
                    harness.seed.context.as_ref(),
                    REPLICATION_OBLIGATION_KEYSPACE,
                )
                .await
                    && keyspace_empty(
                        harness.joiner.context.as_ref(),
                        REPLICATION_OBLIGATION_KEYSPACE,
                    )
                    .await
                    && keyspace_empty(harness.seed.context.as_ref(), REPLICATION_JOB_KEYSPACE).await
                    && keyspace_empty(harness.joiner.context.as_ref(), REPLICATION_JOB_KEYSPACE)
                        .await
            },
        )
        .await?;

        let chained_detail = harness
            .get_sync(&harness.joiner.base_url, &harness.seed_token, &chained.id)
            .await?;
        assert!(chained_detail.last_synced_at.is_some());
        assert!(chained_detail.relationship.status.counters.versions_synced > 0);

        let reverse_detail = harness
            .get_sync(&harness.joiner.base_url, &harness.seed_token, &reverse.id)
            .await?;
        assert!(reverse_detail.last_synced_at.is_none());
        assert_eq!(
            reverse_detail.relationship.status.counters.versions_synced,
            0
        );
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn live_put_replicates() -> TestResult<()> {
    let harness = ReplicationHarness::new("replication-live-put-e2e-group").await?;

    let result = async {
        let bucket = "replication-live-put-e2e";
        let key = "nested/path/object.txt";
        let body = b"replication hello world".to_vec();

        harness.create_buckets(bucket, true).await?;
        let destination_arn = harness.destination_arn(bucket);
        harness
            .configure_replication(bucket, "replication-e2e", true)
            .await?;
        harness
            .assert_replication_destination(bucket, &destination_arn)
            .await?;

        let put_output = harness
            .seed_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let _source_version_id = put_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source put did not return version id"))?
            .to_string();

        harness.wait_for_object(bucket, key).await?;
        harness.assert_object_matches(bucket, key, &body).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// A file removed with all its versions and uploaded again replaces its old copy at the target.
#[tokio::test(flavor = "multi_thread")]
async fn replaced_file_syncs() -> TestResult<()> {
    let harness = ReplicationHarness::new("replaced-file-group").await?;

    let result = async {
        let place = ("replaced-file", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;

        put_text(seed, bucket, key, "old").await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "old", &["old"]).await?;

        remove_versions(seed, bucket, key).await?;
        put_text(seed, bucket, key, "corrected").await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "corrected", &["old", "corrected"]).await?;

        // The next upload of the new file goes on from it.
        put_text(seed, bucket, key, "extended").await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "extended", &["old", "corrected", "extended"]).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// The newest upload is shown at the target, whoever made it, and each other version stays readable.
#[tokio::test(flavor = "multi_thread")]
async fn newest_upload_shown() -> TestResult<()> {
    let harness = ReplicationHarness::new("newest-upload-group").await?;

    let result = async {
        let place = ("newest-upload", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;

        let mut kept = Vec::new();
        for (writer, text) in [
            (seed, "first"),
            (joiner, "edited"),
            (joiner, "edited twice"),
            (seed, "second"),
            (joiner, "edited again"),
        ] {
            put_text(writer, bucket, key, text).await?;
            harness.wait_replication_drained().await?;
            kept.push(text);
            assert_versions(joiner, place, text, &kept).await?;
        }
        remove_versions(seed, bucket, key).await?;
        put_text(seed, bucket, key, "anew").await?;
        harness.wait_replication_drained().await?;
        kept.push("anew");
        assert_versions(joiner, place, "anew", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// A copy from before the update names no sender or no count, and its head has a small count. The
/// next upload of its source is shown, a new edit on top of it as well, and then the source again.
#[tokio::test(flavor = "multi_thread")]
async fn old_copy_follows() -> TestResult<()> {
    let harness = ReplicationHarness::new("old-copy-group").await?;

    let result = async {
        let (bucket, context) = ("old-copy", harness.joiner.context.as_ref());
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        for (key, sender) in [("with-sender.csv", true), ("without-sender.csv", false)] {
            let place = (bucket, key);
            put_text(seed, bucket, key, "first").await?;
            harness.wait_replication_drained().await?;
            age_copy(context, place, 1, sender).await?;
            put_text(seed, bucket, key, "second").await?;
            harness.wait_replication_drained().await?;
            assert_versions(joiner, place, "second", &["first", "second"]).await?;

            age_copy(context, place, 2, sender).await?;
            put_text(joiner, bucket, key, "edited").await?;
            let kept = ["first", "second", "edited"];
            assert_versions(joiner, place, "edited", &kept).await?;
            put_text(seed, bucket, key, "third").await?;
            harness.wait_replication_drained().await?;
            let kept = ["first", "second", "edited", "third"];
            assert_versions(joiner, place, "third", &kept).await?;
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// An edit from before the update moves into the version list when the source uploads the file anew.
#[tokio::test(flavor = "multi_thread")]
async fn old_edit_moves() -> TestResult<()> {
    let harness = ReplicationHarness::new("old-edit-group").await?;

    let result = async {
        let place = ("old-edit", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        put_text(seed, bucket, key, "first").await?;
        harness.wait_replication_drained().await?;
        put_text(joiner, bucket, key, "edited").await?;
        put_text(joiner, bucket, key, "edited twice").await?;
        age_copy(harness.joiner.context.as_ref(), place, 3, false).await?;

        remove_versions(seed, bucket, key).await?;
        put_text(seed, bucket, key, "anew").await?;
        harness.wait_replication_drained().await?;
        let kept = ["first", "edited", "edited twice", "anew"];
        assert_versions(joiner, place, "anew", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// With a sync in each direction a file that one node removes for good and writes anew is shown on
/// the other node again, also where that node wrote the first or the last version itself.
#[tokio::test(flavor = "multi_thread")]
async fn two_way_restarts() -> TestResult<()> {
    let harness = ReplicationHarness::new("two-way-restart-group").await?;

    let result = async {
        let (bucket, plain, edited) = ("two-way-restart", "plain.csv", "edited.csv");
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        let source = (harness.joiner.base_url.as_str(), bucket);
        let target = (harness.seed.net.node_id(), bucket);
        harness
            .sync_buckets(source, target, ApiSyncMode::Continuous)
            .await?;
        for key in [plain, edited] {
            put_text(seed, bucket, key, "first").await?;
        }
        harness.wait_replication_drained().await?;

        // The seed wrote the file, the joiner begins it anew.
        remove_versions(joiner, bucket, plain).await?;
        for text in ["anew", "anew twice"] {
            put_text(joiner, bucket, plain, text).await?;
            harness.wait_replication_drained().await?;
        }
        let kept = ["first", "anew", "anew twice"];
        assert_versions(seed, (bucket, plain), "anew twice", &kept).await?;

        // The joiner wrote the version that both show, the seed begins it anew.
        put_text(joiner, bucket, edited, "edit").await?;
        harness.wait_replication_drained().await?;
        assert_eq!(read_text(seed, bucket, edited, None).await?, "edit");
        remove_versions(seed, bucket, edited).await?;
        for text in ["anew", "anew twice", "anew thrice"] {
            put_text(seed, bucket, edited, text).await?;
            harness.wait_replication_drained().await?;
        }
        let kept = ["first", "edit", "anew", "anew twice", "anew thrice"];
        assert_versions(joiner, (bucket, edited), "anew thrice", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// An upload of the source that was made before an edit at the target and arrives after it is only
/// kept. When the edit is removed that upload is shown, and no older one or a link without original.
#[tokio::test(flavor = "multi_thread")]
async fn removed_edit_follows() -> TestResult<()> {
    let harness = ReplicationHarness::new("removed-edit-group").await?;

    let result = async {
        let key = "data.csv";
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        for (bucket, mode) in [
            ("removed-edit-copy", ApiSyncMode::Continuous),
            ("removed-edit-link", ApiSyncMode::Reference),
        ] {
            harness.create_buckets(bucket, true).await?;
            let source = (harness.seed.base_url.as_str(), bucket);
            let target = (harness.joiner.config.node_id, bucket);
            let sync = harness.sync_buckets(source, target, mode).await?;
            put_text(seed, bucket, key, "first").await?;
            harness.wait_replication_drained().await?;
            assert_eq!(read_text(joiner, bucket, key, None).await?, "first");

            harness.end_sync(&sync, bucket).await?;
            remove_versions(seed, bucket, key).await?;
            put_text(seed, bucket, key, "on its way").await?;
            let edit = put_text(joiner, bucket, key, "edited").await?;
            match mode {
                ApiSyncMode::Continuous => harness.sync_existing(source, target).await?,
                _ => drop(harness.sync_buckets(source, target, mode).await?),
            }
            wait_versions(joiner, bucket, key, 3).await?;
            harness.wait_replication_drained().await?;
            assert_eq!(read_text(joiner, bucket, key, None).await?, "edited");

            let delete = joiner.delete_object().bucket(bucket).key(key);
            delete.version_id(edit).send().await?;
            let shown = read_text(joiner, bucket, key, None).await?;
            assert_eq!(shown, "on its way", "{bucket}");
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Storage rules that are set at the target while an upload of the source is on its way do not hide
/// that upload.
#[tokio::test(flavor = "multi_thread")]
async fn rules_meet_upload() -> TestResult<()> {
    let harness = ReplicationHarness::new("rules-upload-group").await?;

    let result = async {
        let place = ("rules-upload", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        let sync = harness.sync_pair(bucket).await?;
        put_text(seed, bucket, key, "first").await?;
        harness.wait_replication_drained().await?;

        harness.end_sync(&sync, bucket).await?;
        put_text(seed, bucket, key, "on its way").await?;
        harness.set_rules(&harness.joiner.base_url, place).await?;
        let source = (harness.seed.base_url.as_str(), bucket);
        let target = (harness.joiner.config.node_id, bucket);
        harness.sync_existing(source, target).await?;
        assert_eq!(version_ids(joiner, bucket, key).await?.len(), 3);
        assert_versions(joiner, place, "on its way", &["first", "on its way"]).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// Two sources write one name at the target: the later upload is shown, and after its removal the
/// one before it.
#[tokio::test(flavor = "multi_thread")]
async fn later_source_shown() -> TestResult<()> {
    let harness = ReplicationHarness::new("two-sources-group").await?;

    let result = async {
        let (one, two, place) = ("source-one", "source-two", ("two-sources", "data.csv"));
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.create_bucket_pair(one, place.0).await?;
        seed.create_bucket().bucket(two).send().await?;
        for source in [one, two] {
            let source = (harness.seed.base_url.as_str(), source);
            let target = (harness.joiner.config.node_id, place.0);
            harness
                .sync_buckets(source, target, ApiSyncMode::Continuous)
                .await?;
        }

        let mut kept = Vec::new();
        let mut newest = String::new();
        for (source, text) in [
            (one, "one"),
            (one, "one again"),
            (two, "two"),
            (one, "one last"),
        ] {
            newest = put_text(seed, source, place.1, text).await?;
            harness.wait_replication_drained().await?;
            kept.push(text);
            assert_versions(joiner, place, text, &kept).await?;
        }
        let delete = joiner.delete_object().bucket(place.0).key(place.1);
        delete.version_id(newest).send().await?;
        kept.pop();
        assert_versions(joiner, place, "two", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// An upload in parts that began before its name was overwritten and removed for good, and ends
/// after that, is the newest one everywhere.
#[tokio::test(flavor = "multi_thread")]
async fn long_upload_shown() -> TestResult<()> {
    let harness = ReplicationHarness::new("long-upload-group").await?;

    let result = async {
        let place = ("long-upload", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;

        let begun = seed.create_multipart_upload().bucket(bucket).key(key);
        let begun = begun.send().await?;
        let part = seed.upload_part().bucket(bucket).key(key).part_number(1);
        let part = part.set_upload_id(begun.upload_id.clone());
        let part = part
            .body(ByteStream::from_static(b"in parts"))
            .send()
            .await?;
        for text in ["first", "second"] {
            put_text(seed, bucket, key, text).await?;
            harness.wait_replication_drained().await?;
        }
        remove_versions(seed, bucket, key).await?;

        let part = CompletedPart::builder()
            .part_number(1)
            .set_e_tag(part.e_tag)
            .build();
        let parts = CompletedMultipartUpload::builder().parts(part).build();
        let complete = seed.complete_multipart_upload().bucket(bucket).key(key);
        let complete = complete.set_upload_id(begun.upload_id);
        complete.multipart_upload(parts).send().await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "in parts", &["first", "second", "in parts"]).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// A source that was set back to an older state, as from a backup, no longer knows what it sent
/// since. Its next upload is still the newest one at the target.
#[tokio::test(flavor = "multi_thread")]
async fn restored_source_wins() -> TestResult<()> {
    let harness = ReplicationHarness::new("restored-source-group").await?;

    let result = async {
        let place = ("restored-source", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        put_text(seed, bucket, key, "first").await?;
        harness.wait_replication_drained().await?;

        let context = harness.seed.context.as_ref();
        let head_key = BlobHeadKey::new(bucket, key).to_bytes()?;
        let head = stored_row(context, BLOB_HEAD_KEYSPACE, head_key.clone()).await;
        for text in ["second", "third"] {
            put_text(seed, bucket, key, text).await?;
            harness.wait_replication_drained().await?;
        }
        let head = head.ok_or_else(|| std::io::Error::other("the source has no head"))?;
        store_row(context, BLOB_HEAD_KEYSPACE, head_key, head).await;
        assert_eq!(read_text(seed, bucket, key, None).await?, "first");

        put_text(seed, bucket, key, "after the backup").await?;
        harness.wait_replication_drained().await?;
        let kept = ["first", "second", "third", "after the backup"];
        assert_versions(joiner, place, "after the backup", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// Removing the old copy at the target for good shows the file that its source wrote anew.
#[tokio::test(flavor = "multi_thread")]
async fn removed_copy_follows() -> TestResult<()> {
    let harness = ReplicationHarness::new("removed-copy-group").await?;

    let result = async {
        let key = "data.csv";
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        for (bucket, mode) in [
            ("removed-copy", ApiSyncMode::Continuous),
            ("removed-link", ApiSyncMode::Reference),
        ] {
            harness.create_buckets(bucket, true).await?;
            let source = (harness.seed.base_url.as_str(), bucket);
            let target = (harness.joiner.config.node_id, bucket);
            harness.sync_buckets(source, target, mode).await?;
            let old = put_text(seed, bucket, key, "old").await?;
            harness.wait_replication_drained().await?;
            remove_versions(seed, bucket, key).await?;
            put_text(seed, bucket, key, "corrected").await?;
            harness.wait_replication_drained().await?;

            let delete = joiner.delete_object().bucket(bucket).key(key);
            delete.version_id(old).send().await?;
            let text = read_text(joiner, bucket, key, None).await?;
            assert_eq!(text, "corrected", "{bucket}");
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Storage rules that are set at the target do not put its copy ahead of the source.
#[tokio::test(flavor = "multi_thread")]
async fn ruled_copy_updates() -> TestResult<()> {
    let harness = ReplicationHarness::new("ruled-update-group").await?;

    let result = async {
        let place = ("ruled-update", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        let mut kept = vec!["first"];
        put_text(seed, bucket, key, "first").await?;
        harness.wait_replication_drained().await?;
        for text in ["second", "third"] {
            harness.set_rules(&harness.joiner.base_url, place).await?;
            put_text(seed, bucket, key, text).await?;
            harness.wait_replication_drained().await?;
            kept.push(text);
            assert_versions(joiner, place, text, &kept).await?;
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Two runs copy one result file to a bucket on another node, each from a staging key of its
/// own, as an output capture does.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_output_replaces() -> TestResult<()> {
    let harness = ReplicationHarness::new("repeated-output-group").await?;

    let result = async {
        let (stage, results, key) = ("output-stage", "run-results", "report.txt");
        harness.create_bucket_pair(stage, results).await?;
        let context = harness.seed.context.as_ref();
        let source_node = harness.seed.net.node_id();
        let group_id = Ulid::from_string(&harness.group_id)?;
        let auth = AuthContext {
            user_id: harness.seed.user_id,
            realm_id: harness.seed.realm_id,
            path_restrictions: None,
            session: None,
        };
        for (staged, text) in [("first", "first run"), ("second", "second run")] {
            let version_id = put_text(&harness.seed_client, stage, staged, text).await?;
            let load = SourceAuthOperation::new(auth.clone(), group_id, source_node);
            let copy = ReplicateScopeOperation::new(ReplicateScopeInput {
                bucket: stage.to_string(),
                target: ReplicateScopeTarget::Version {
                    key: staged.to_string(),
                    version_id: Ulid::from_string(&version_id)?,
                },
                target_node_id: harness.joiner.config.node_id,
                auth_context: auth.clone(),
                replicate_delete_markers: false,
                mode: ReplicationMode::OnDemand,
            })
            .with_routing(node_routing(context))
            .with_source_authorization(drive(load, context).await?)
            .with_destination(
                results.to_string(),
                key.to_string(),
                source_node,
                auth.clone(),
            );
            let copied = drive(copy, context).await?;
            assert_eq!((copied.replicated, copied.failed), (1, 0), "{copied:?}");
        }
        let kept = ["first run", "second run"];
        assert_versions(&harness.joiner_client, (results, key), "second run", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// A received file that was renamed at the target gives way to a later upload of its new name.
#[tokio::test(flavor = "multi_thread")]
async fn renamed_copy_joins() -> TestResult<()> {
    let harness = ReplicationHarness::new("renamed-copy-group").await?;

    let result = async {
        let bucket = "renamed-copy";
        let place = (bucket, "kept/data.csv");
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        let sync = harness.sync_pair(bucket).await?;
        put_text(seed, bucket, "raw/data.csv", "received").await?;
        harness.wait_replication_drained().await?;
        put_text(seed, bucket, place.1, "before the rename").await?;
        harness.wait_replication_drained().await?;
        remove_versions(joiner, bucket, place.1).await?;

        // A bucket with a sync cannot be renamed in, so it ends first and is made again.
        harness.end_sync(&sync, bucket).await?;
        let base_url = &harness.joiner.base_url;
        let url = format!("{base_url}/api/v1/data/buckets/{bucket}/storage/rename");
        let body = json!({ "from": "raw/", "to": "kept/", "keys": ["raw/data.csv"] });
        let (status, answer) = harness.call(reqwest::Method::POST, url, Some(body)).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let source = (harness.seed.base_url.as_str(), bucket);
        let target = (harness.joiner.config.node_id, bucket);
        harness.sync_existing(source, target).await?;
        let kept = ["received", "before the rename"];
        assert_versions(joiner, place, "received", &kept).await?;

        put_text(seed, bucket, place.1, "after the rename").await?;
        harness.wait_replication_drained().await?;
        let kept = ["received", "before the rename", "after the rename"];
        assert_versions(joiner, place, "after the rename", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// The target's own file of a name and that of the source: the later upload is shown, and when it
/// is removed the newest remaining one, whoever made it.
#[tokio::test(flavor = "multi_thread")]
async fn own_file_joins() -> TestResult<()> {
    let harness = ReplicationHarness::new("own-file-group").await?;

    let result = async {
        let place = ("own-file", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.create_buckets(bucket, true).await?;
        put_text(joiner, bucket, key, "own").await?;
        let source = (harness.seed.base_url.as_str(), bucket);
        let target = (harness.joiner.config.node_id, bucket);
        harness
            .sync_buckets(source, target, ApiSyncMode::Continuous)
            .await?;

        let sent = put_text(seed, bucket, key, "sent").await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "sent", &["own", "sent"]).await?;
        let later = put_text(joiner, bucket, key, "own later").await?;
        assert_versions(joiner, place, "own later", &["own", "sent", "own later"]).await?;
        for (version_id, shown, kept) in [
            (later, "sent", &["own", "sent"][..]),
            (sent, "own", &["own"]),
        ] {
            let delete = joiner.delete_object().bucket(bucket).key(key);
            delete.version_id(version_id).send().await?;
            assert_versions(joiner, place, shown, kept).await?;
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// With a sync in each direction, each edit made on top of the other node's file is shown there.
#[tokio::test(flavor = "multi_thread")]
async fn two_way_follows() -> TestResult<()> {
    let harness = ReplicationHarness::new("two-way-group").await?;

    let result = async {
        let place = ("two-way", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        let source = (harness.joiner.base_url.as_str(), bucket);
        let target = (harness.seed.net.node_id(), bucket);
        harness
            .sync_buckets(source, target, ApiSyncMode::Continuous)
            .await?;

        let mut kept = Vec::new();
        for (writer, text) in [
            (seed, "seed one"),
            (joiner, "joiner two"),
            (joiner, "joiner three"),
            (seed, "seed four"),
            (joiner, "joiner five"),
        ] {
            put_text(writer, bucket, key, text).await?;
            harness.wait_replication_drained().await?;
            kept.push(text);
            assert_versions(seed, place, text, &kept).await?;
            assert_versions(joiner, place, text, &kept).await?;
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// In a chain of three nodes an edit on the last one is shown there until the first one uploads
/// again, and a file that was uploaded anew gets through.
#[tokio::test(flavor = "multi_thread")]
async fn chain_shows_newest() -> TestResult<()> {
    let harness = ReplicationHarness::new("chain-newest-group").await?;
    let (last, end) = harness.add_node().await?;

    let result = async {
        let (bucket, first) = ("chain-newest", &harness.joiner_client);
        let contexts = harness.contexts(&last);
        harness.create_buckets(bucket, true).await?;
        end.create_bucket().bucket(bucket).send().await?;
        for (base_url, target) in [
            (&harness.joiner.base_url, harness.seed.net.node_id()),
            (&harness.seed.base_url, last.config.node_id),
        ] {
            let (source, target) = ((base_url.as_str(), bucket), (target, bucket));
            harness
                .sync_buckets(source, target, ApiSyncMode::Continuous)
                .await?;
        }

        let (edited, plain) = ("edited.csv", "plain.csv");
        for key in [edited, plain] {
            put_text(first, bucket, key, "first").await?;
        }
        wait_queues_empty(&contexts).await?;
        put_text(&end, bucket, edited, "edit").await?;
        assert_versions(&end, (bucket, edited), "edit", &["first", "edit"]).await?;
        put_text(first, bucket, edited, "second").await?;
        wait_queues_empty(&contexts).await?;
        assert_versions(
            &end,
            (bucket, edited),
            "second",
            &["first", "edit", "second"],
        )
        .await?;

        for key in [edited, plain] {
            remove_versions(first, bucket, key).await?;
            put_text(first, bucket, key, "anew").await?;
        }
        wait_queues_empty(&contexts).await?;
        let kept = ["first", "edit", "second", "anew"];
        assert_versions(&end, (bucket, edited), "anew", &kept).await?;
        assert_versions(&end, (bucket, plain), "anew", &["first", "anew"]).await
    }
    .await;

    last.shutdown().await;
    harness.shutdown().await;
    result
}

/// Three people write one file on three nodes before anything is delivered. All nodes end with the
/// newest of the three and keep the others.
#[tokio::test(flavor = "multi_thread")]
async fn three_writers_agree() -> TestResult<()> {
    let harness = ReplicationHarness::new("three-writers-group").await?;
    let (last, end) = harness.add_node().await?;

    let result = async {
        let (bucket, key) = ("three-writers", "data.csv");
        let contexts = harness.contexts(&last);
        harness.create_buckets(bucket, true).await?;
        end.create_bucket().bucket(bucket).send().await?;
        let (seed_node, seed_url) = (harness.seed.net.node_id(), &harness.seed.base_url);
        for (base_url, target) in [
            (&harness.joiner.base_url, seed_node),
            (&last.base_url, seed_node),
            (seed_url, harness.joiner.config.node_id),
            (seed_url, last.config.node_id),
        ] {
            let (source, target) = ((base_url.as_str(), bucket), (target, bucket));
            harness
                .sync_buckets(source, target, ApiSyncMode::Continuous)
                .await?;
        }

        let clients = [&harness.joiner_client, &harness.seed_client, &end];
        let mut kept = Vec::new();
        for round in [["a", "b", "c"], ["d", "e", "f"]] {
            for (client, text) in clients.into_iter().zip(round) {
                put_text(client, bucket, key, text).await?;
            }
            wait_queues_empty(&contexts).await?;
            kept.extend(round);
            for client in clients {
                assert_versions(client, (bucket, key), round[2], &kept).await?;
            }
        }
        Ok(())
    }
    .await;

    last.shutdown().await;
    harness.shutdown().await;
    result
}

/// A link to a file of the source follows when that file is removed and uploaded again.
#[tokio::test(flavor = "multi_thread")]
async fn replaced_link_follows() -> TestResult<()> {
    let harness = ReplicationHarness::new("replaced-link-group").await?;

    let result = async {
        let (bucket, key) = ("replaced-link", "data.csv");
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.create_buckets(bucket, true).await?;
        let source = (harness.seed.base_url.as_str(), bucket);
        let target = (harness.joiner.config.node_id, bucket);
        harness
            .sync_buckets(source, target, ApiSyncMode::Reference)
            .await?;

        put_text(seed, bucket, key, "old").await?;
        harness.wait_replication_drained().await?;
        assert_eq!(read_text(joiner, bucket, key, None).await?, "old");

        // The old link has no bytes of its own, so only the new one can be read afterwards.
        remove_versions(seed, bucket, key).await?;
        put_text(seed, bucket, key, "corrected").await?;
        harness.wait_replication_drained().await?;
        assert_eq!(version_ids(joiner, bucket, key).await?.len(), 2);
        assert_eq!(read_text(joiner, bucket, key, None).await?, "corrected");
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Setting the storage rules of one file works on a new file and on a received copy, and it is no
/// edit: the copy still follows its source.
#[tokio::test(flavor = "multi_thread")]
async fn ruled_copy_syncs() -> TestResult<()> {
    let harness = ReplicationHarness::new("ruled-copy-group").await?;

    let result = async {
        let place = ("ruled-copy", "data.csv");
        let (bucket, key) = place;
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        harness.sync_pair(bucket).await?;
        put_text(seed, bucket, key, "old").await?;
        harness.wait_replication_drained().await?;

        for base_url in [&harness.joiner.base_url, &harness.seed.base_url] {
            harness.set_rules(base_url, place).await?;
        }
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "old", &["old"]).await?;

        remove_versions(seed, bucket, key).await?;
        put_text(seed, bucket, key, "corrected").await?;
        harness.wait_replication_drained().await?;
        assert_versions(joiner, place, "corrected", &["old", "corrected"]).await
    }
    .await;

    harness.shutdown().await;
    result
}

/// A bucket with files never joins a distributed bucket. One that leaves goes on as an ordinary
/// bucket: its later writes come after those of the set, and it syncs like any other.
#[tokio::test(flavor = "multi_thread")]
async fn left_bucket_syncs() -> TestResult<()> {
    let harness = ReplicationHarness::new("left-bucket-group").await?;

    let result = async {
        let (seed, joiner) = (&harness.seed_client, &harness.joiner_client);
        let (seed_node, joiner_node) = (harness.seed.net.node_id(), harness.joiner.config.node_id);
        let (post, key) = (reqwest::Method::POST, "data.csv");
        let sets = format!(
            "{}/api/v1/data/groups/{}/distributed-buckets",
            harness.seed.base_url, harness.group_id
        );
        // The seed coordinates the only range of a set, then the joiner asks for a copy of it.
        let join = async |bucket: &str| -> TestResult<(String, Value)> {
            let nodes = [seed_node.to_string()];
            let body = json!({ "bucket": bucket, "layout": "sharding", "nodes": nodes });
            let (status, set) = harness.call(post.clone(), sets.clone(), Some(body)).await?;
            assert_eq!(status, StatusCode::CREATED, "{set}");
            assert_eq!(set["active"], true, "{set}");
            let url = format!("{sets}/{}", set["set_id"].as_str().unwrap_or_default());
            let (_, set) = harness
                .call(reqwest::Method::GET, url.clone(), None)
                .await?;
            let body = json!({
                "node_id": joiner_node.to_string(),
                "coverage": "assigned",
                "strategy": "copy",
                "ranges": [set["ranges"][0]["range_id"]],
            });
            let (admission, url) = (format!("{url}/admission"), format!("{url}/members"));
            let (status, answer) = harness.call(post.clone(), url.clone(), Some(body)).await?;
            assert_eq!(status, StatusCode::CREATED, "{answer}");
            let joined = joiner_node.to_string();
            let of_joiner = |answer: Value| {
                let mut members = answer["members"].as_array().into_iter().flatten();
                let member = members.find(|member| member["node_id"] == joined.as_str());
                member.cloned().unwrap_or(answer)
            };
            let member = std::sync::Mutex::new(of_joiner(answer));
            // A node that says it is busy has not decided yet, so it is asked again.
            wait_until("answer of the joiner", shared::WAIT_CAP, || async {
                let busy = || member.lock().unwrap()["error"].to_string().contains("busy");
                let again = harness.call(post.clone(), admission.clone(), None);
                if busy()
                    && let Ok((StatusCode::OK, answer)) = again.await
                {
                    *member.lock().unwrap() = of_joiner(answer);
                }
                !busy()
            })
            .await?;
            Ok((url, member.into_inner()?))
        };

        joiner.create_bucket().bucket("set-refused").send().await?;
        put_text(joiner, "set-refused", key, "own").await?;
        let (_, refused) = join("set-refused").await?;
        assert_eq!(refused["admitted"], false, "{refused}");
        assert!(refused["error"].to_string().contains("exists"), "{refused}");
        assert_versions(joiner, ("set-refused", key), "own", &["own"]).await?;

        let bucket = "set-left";
        let (members, member) = join(bucket).await?;
        assert_eq!(member["admitted"], true, "{member}");
        let version_id = put_text(seed, bucket, key, "of the set").await?;
        let version = VersionKey::new(bucket, key, Ulid::from_string(&version_id)?).to_bytes()?;
        let context = harness.joiner.context.as_ref();
        let maintain = async || {
            for (node_id, context) in [
                (seed_node, harness.seed.context.as_ref()),
                (joiner_node, context),
            ] {
                let ids = Some((node_id, harness.seed.realm_id));
                let pass = maintain_ranges(ids, &BTreeMap::new(), None, Default::default());
                let _ = drive(pass, context).await;
            }
        };
        wait_until("copy of the member", shared::WAIT_CAP, || async {
            maintain().await;
            let row = stored_row(context, BLOB_VERSIONS_KEYSPACE, version.clone()).await;
            let version = row.and_then(|row| BlobVersion::from_bytes(&row).ok());
            version.is_some_and(|version| version.is_materialized())
        })
        .await?;
        harness.wait_replication_drained().await?;

        let member_id = member["member_id"].as_str().unwrap_or_default();
        let leave = format!("{members}/{member_id}");
        let (status, answer) = harness.call(reqwest::Method::DELETE, leave, None).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        wait_until("release of the member bucket", shared::WAIT_CAP, || async {
            maintain().await;
            let row = stored_row(context, S3_BUCKET_KEYSPACE, bucket.as_bytes().to_vec()).await;
            let info = row.and_then(|row| BucketInfo::from_bytes(&row).ok());
            info.is_some_and(|info| info.distribution.is_none())
        })
        .await?;

        put_text(joiner, bucket, key, "own second").await?;
        let third = put_text(joiner, bucket, key, "own third").await?;
        let delete = joiner.delete_object().bucket(bucket).key(key);
        delete.version_id(third).send().await?;
        let kept = ["of the set", "own second"];
        assert_versions(joiner, (bucket, key), "own second", &kept).await?;

        let copy = ("set-left-copy", key);
        seed.create_bucket().bucket(copy.0).send().await?;
        let source = (harness.joiner.base_url.as_str(), bucket);
        harness.sync_existing(source, (seed_node, copy.0)).await?;
        assert_eq!(read_text(seed, copy.0, key, None).await?, "own second");
        remove_versions(joiner, bucket, key).await?;
        put_text(joiner, bucket, key, "own again").await?;
        harness.wait_replication_drained().await?;
        let kept = ["of the set", "own second", "own again"];
        assert_versions(seed, copy, "own again", &kept).await
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_marker_replicates() -> TestResult<()> {
    let harness = ReplicationHarness::new("replication-delete-marker-e2e-group").await?;

    let result = async {
        let bucket = "replication-delete-marker-e2e";
        let key = "nested/path/deleted-object.txt";
        let body = b"delete marker replication hello world".to_vec();

        harness.create_buckets(bucket, true).await?;
        harness
            .configure_replication(bucket, "replication-delete-marker-e2e", true)
            .await?;

        let put_output = harness
            .seed_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let source_version_id = put_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("source put did not return version id"))?
            .to_string();

        harness.wait_for_object(bucket, key).await?;

        let delete_output = harness
            .seed_client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await?;
        assert_eq!(delete_output.delete_marker(), Some(true));
        let marker_version_id = delete_output
            .version_id()
            .ok_or_else(|| {
                std::io::Error::other("delete object did not return delete-marker version id")
            })?
            .to_string();

        wait_until(
            "replicated delete marker visibility",
            shared::WAIT_CAP,
            || {
                let joiner_client = harness.joiner_client.clone();
                async move {
                    joiner_client
                        .head_object()
                        .bucket(bucket)
                        .key(key)
                        .send()
                        .await
                        .is_err()
                }
            },
        )
        .await?;

        let current_head_error = harness
            .joiner_client
            .head_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await;
        assert!(current_head_error.is_err());

        let current_get_error = harness
            .joiner_client
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await;
        assert!(current_get_error.is_err());

        let marker_get_error = harness
            .joiner_client
            .get_object()
            .bucket(bucket)
            .key(key)
            .version_id(marker_version_id)
            .send()
            .await;
        assert_eq!(
            error_code(&marker_get_error).as_deref(),
            Some("MethodNotAllowed")
        );

        let prior_version = harness
            .joiner_client
            .get_object()
            .bucket(bucket)
            .key(key)
            .version_id(source_version_id)
            .send()
            .await?;
        let prior_bytes = prior_version.body.collect().await?.into_bytes().to_vec();
        assert_eq!(prior_bytes, body);
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn creates_destination_bucket() -> TestResult<()> {
    // Incoming replication now auto-creates a missing destination bucket, so a
    // target-side pre-create is no longer required for delivery.
    let harness = ReplicationHarness::new("replication-missing-destination-group").await?;

    let result = async {
        let bucket = "replication-missing-destination";
        let key = "objects/auto-created.txt";
        let body = b"missing destination bucket".to_vec();

        harness.create_buckets(bucket, false).await?;
        harness
            .configure_replication(bucket, "replication-missing-destination", true)
            .await?;

        harness
            .seed_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;

        harness.wait_for_object(bucket, key).await?;
        harness.assert_object_matches(bucket, key, &body).await?;

        let joiner_buckets = harness.joiner_client.list_buckets().send().await?;
        assert!(
            joiner_buckets
                .buckets()
                .iter()
                .any(|entry| entry.name().unwrap_or_default() == bucket)
        );
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn repair_honors_restrictions() -> TestResult<()> {
    // A lost enqueue is replayed from the durable obligation, so that record
    // must still carry the writer's scope or the write escalates to unscoped.
    let harness = ReplicationHarness::new("replication-obligation-repair-group").await?;

    let result = async {
        let bucket = "replication-obligation-repair";
        let scoped_key = "scoped/blocked.txt";

        harness.create_buckets(bucket, true).await?;
        harness
            .configure_replication(bucket, "replication-obligation-repair", true)
            .await?;

        let scoped_client = harness
            .create_seed_client(vec![CreatePathRestriction {
                pattern: format!("{bucket}/scoped/**"),
                permission: "WRITE".to_string(),
            }])
            .await?;
        let put_output = scoped_client
            .put_object()
            .bucket(bucket)
            .key(scoped_key)
            .body(ByteStream::from_static(b"scoped stays local"))
            .send()
            .await?;
        let version_id: Ulid = put_output
            .version_id()
            .ok_or_else(|| std::io::Error::other("scoped put did not return version id"))?
            .parse()?;

        let group_root = group_permission_path(
            harness.seed.realm_id,
            harness.group_id.parse()?,
            harness.seed.net.node_id(),
        );
        let record = LiveObligationRecord::new(
            harness.seed.net.node_id(),
            AuthContext {
                user_id: harness.seed.user_id,
                realm_id: harness.seed.realm_id,
                path_restrictions: Some(vec![PathRestriction {
                    pattern: format!("{group_root}/{bucket}/scoped/**"),
                    permission: Permission::WRITE,
                }]),
                session: None,
            },
            bucket.to_string(),
            scoped_key.to_string(),
            version_id,
            false,
        );
        let obligation_key = live_obligation_key(&record)?;
        let Event::Storage(StorageEvent::WriteResult { .. }) = harness
            .seed
            .context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REPLICATION_OBLIGATION_KEYSPACE,
                key: obligation_key,
                value: record.to_bytes()?.into(),
                txn_id: None,
            })
            .await
        else {
            return Err(std::io::Error::other("obligation write failed").into());
        };

        wait_until(
            "replication obligation repair",
            shared::WAIT_CAP,
            || async {
                keyspace_empty(
                    harness.seed.context.as_ref(),
                    REPLICATION_OBLIGATION_KEYSPACE,
                )
                .await
                    && keyspace_empty(harness.seed.context.as_ref(), REPLICATION_JOB_KEYSPACE).await
            },
        )
        .await?;

        harness.assert_object_absent(bucket, scoped_key).await?;
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_replication_paths() -> TestResult<()> {
    let harness = ReplicationHarness::new("replication-scoped-credential-group").await?;

    let result = async {
        let bucket = "replication-scoped-credentials";
        let scoped_key = "scoped/blocked.txt";
        let control_key = "control/replicates.txt";
        let scoped_body = b"scoped credentials should stay local".to_vec();
        let control_body = b"unrestricted credentials still replicate".to_vec();

        harness.create_buckets(bucket, true).await?;
        harness
            .configure_replication(bucket, "replication-scoped-credential", true)
            .await?;

        let scoped_client = harness
            .create_seed_client(vec![CreatePathRestriction {
                pattern: format!("{bucket}/scoped/**"),
                permission: "WRITE".to_string(),
            }])
            .await?;

        scoped_client
            .put_object()
            .bucket(bucket)
            .key(scoped_key)
            .body(ByteStream::from(scoped_body.clone()))
            .send()
            .await?;
        harness
            .wait_seed_object(bucket, scoped_key, &scoped_body)
            .await?;

        harness
            .seed_client
            .put_object()
            .bucket(bucket)
            .key(control_key)
            .body(ByteStream::from(control_body.clone()))
            .send()
            .await?;

        harness.wait_for_object(bucket, control_key).await?;
        harness
            .assert_object_matches(bucket, control_key, &control_body)
            .await?;
        // The control write followed the scoped one, so with the queues empty both were handled.
        harness.wait_replication_drained().await?;
        harness.assert_object_absent(bucket, scoped_key).await?;

        let scoped_destination_get = harness
            .joiner_client
            .get_object()
            .bucket(bucket)
            .key(scoped_key)
            .send()
            .await;
        assert_eq!(
            error_status(&scoped_destination_get),
            Some(404),
            "the scoped object must be absent on the joiner, not merely forbidden"
        );
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Sets a bucket's compression on one node through REST; `None` turns it off.
async fn set_compression(
    base_url: &str,
    token: &str,
    bucket: &str,
    level: Option<u8>,
) -> TestResult<()> {
    let body = match level {
        Some(level) => serde_json::json!({ "mode": "zstd", "level": level }),
        None => serde_json::json!({ "mode": "off" }),
    };
    let response = reqwest::Client::new()
        .put(format!(
            "{base_url}/api/v1/data/buckets/{bucket}/storage/compression"
        ))
        .bearer_auth(token)
        .json(&body)
        .send()
        .await?;
    if response.status() != StatusCode::OK {
        return Err(std::io::Error::other(format!(
            "setting compression returned {}",
            response.status()
        ))
        .into());
    }
    Ok(())
}

async fn location_row(context: &DriverContext, key: Vec<u8>) -> TestResult<bool> {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: key.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value.is_some()),
        event => Err(std::io::Error::other(format!("unexpected read event: {event:?}")).into()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compression_matrix_replicates() -> TestResult<()> {
    // Each node stores its copy with its own bucket setting, whatever the sender used.
    let harness = ReplicationHarness::new("replication-compression-group").await?;

    let result = async {
        let cases = [
            ("compressed-to-raw", Some(9), None),
            ("raw-to-compressed", None, Some(3)),
            ("compressed-levels", Some(3), Some(9)),
        ];
        for (bucket, seed_level, joiner_level) in cases {
            // Several compressible frames, and distinct content per case.
            let body = format!("{bucket} research data ")
                .repeat(150_000)
                .into_bytes();
            let hash = *blake3::hash(&body).as_bytes();
            harness.create_buckets(bucket, true).await?;
            let token = &harness.seed_token;
            set_compression(&harness.seed.base_url, token, bucket, seed_level).await?;
            set_compression(&harness.joiner.base_url, token, bucket, joiner_level).await?;
            harness.configure_replication(bucket, bucket, false).await?;

            harness
                .seed_client
                .put_object()
                .bucket(bucket)
                .key("data.txt")
                .body(ByteStream::from(body.clone()))
                .send()
                .await?;

            harness
                .assert_object_matches(bucket, "data.txt", &body)
                .await?;
            let nodes = [
                (harness.seed.context.as_ref(), seed_level),
                (harness.joiner.context.as_ref(), joiner_level),
            ];
            for (context, level) in nodes {
                let class = level.map_or(EncodingClass::Raw, |level| EncodingClass::Zstd { level });
                let key = BlobLocationKey::new(hash, class, BackendRef::node_default());
                assert!(
                    location_row(context, key.to_bytes()).await?,
                    "{bucket}: expected a {class:?} copy"
                );
            }
        }
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}

/// Turns on `node_managed` encryption of `bucket` through S3.
async fn encrypt_bucket(client: &S3Client, bucket: &str) -> TestResult<()> {
    use aws_sdk_s3::types::{
        ServerSideEncryption, ServerSideEncryptionByDefault, ServerSideEncryptionConfiguration,
        ServerSideEncryptionRule,
    };
    let default = ServerSideEncryptionByDefault::builder()
        .sse_algorithm(ServerSideEncryption::Aes256)
        .build()?;
    let rule = ServerSideEncryptionRule::builder()
        .apply_server_side_encryption_by_default(default)
        .build();
    let configuration = ServerSideEncryptionConfiguration::builder()
        .rules(rule)
        .build()?;
    client
        .put_bucket_encryption()
        .bucket(bucket)
        .server_side_encryption_configuration(configuration)
        .send()
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn encrypted_sync_regrants() -> TestResult<()> {
    // The locked target reads the copy with a scoped key of its own bucket alone.
    let harness = ReplicationHarness::new("replication-encrypted-group").await?;

    let result = async {
        let (source, target) = ("encrypted-source", "encrypted-target");
        let key = "sealed/object.txt";
        let body = b"sealed on the source, granted to the target".repeat(64);
        let (http, token) = (reqwest::Client::new(), &harness.seed_token);
        let base = &harness.joiner.base_url;
        shared::add_user(harness.joiner.context.as_ref(), harness.seed.user_id).await?;
        harness.create_bucket_pair(source, target).await?;
        encrypt_bucket(&harness.seed_client, source).await?;
        let user_private = SecretBytes::new(vec![7; 32]);
        let user_public = public_key_of(&user_private).unwrap();
        let response = http
            .post(format!("{base}/api/v1/access/users/me/keys"))
            .bearer_auth(token)
            .json(&json!({"key_id":"sync-reader","public_key":STANDARD.encode(user_public),"has_recovery":true}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::CREATED);
        let encryption = format!("{base}/api/v1/data/buckets/{target}/storage/encryption");
        let response = http
            .put(&encryption)
            .bearer_auth(token)
            .json(&json!({"mode":"vault_locked","expected_generation":0}))
            .send()
            .await?;
        let status = response.status();
        let body_text = response.text().await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "enable vault_locked failed: {body_text}"
        );
        // The unlocked target issues a scoped key at once; the read below happens while locked.
        let response = http
            .post(format!("{base}/api/v1/data/buckets/{target}/abe/requests"))
            .bearer_auth(token)
            .json(&json!({"scope":{"kind":"subtree","value":"sealed/"}}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let issued: serde_json::Value = response.json().await?;
        let grant = KeyGrant::from_bytes(&STANDARD.decode(issued["record"].as_str().unwrap())?)?;
        let parameters = grant.context.request.parameters.public()?;
        let private: &[u8; 32] = user_private.expose().try_into()?;
        let sealed = SealedSecret {
            enc: grant.enc,
            ciphertext: grant.ciphertext.clone(),
        };
        let transport = [&grant.enc[..], &grant.ciphertext].concat();
        let scoped = UserKey::open(&parameters, &transport, |_| {
            open_sealed(private, &sealed, GRANT_PURPOSE, &grant.context.bytes().unwrap())
                .map_err(|_| aruna_kpabe::Error)
        })?;
        let response = http
            .post(format!("{encryption}/lock"))
            .bearer_auth(token)
            .send()
            .await?;
        assert!(response.status().is_success());
        let relationship = harness
            .post_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                CreateSyncRequest {
                    source: SyncSourceRequest {
                        bucket: source.to_string(),
                        prefix: None,
                    },
                    target: SyncTargetRequest {
                        node_id: harness.joiner.config.node_id.to_string(),
                        bucket: target.to_string(),
                        prefix: None,
                    },
                    mode: ApiSyncMode::Continuous,
                    reference_handling: ApiReferenceHandling::Materialize,
                    replicate_deletes: false,
                    plaintext: false,
                },
            )
            .await?;
        assert!(!relationship.plaintext);

        let put = harness
            .seed_client
            .put_object()
            .bucket(source)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        // The target published its own envelope and object key for the copy.
        let version = put.version_id().unwrap_or_default();
        let query = [("bucket", target), ("key", key), ("version_id", version)];
        let envelope_route = format!("{base}/api/v1/data/blobs/envelope");
        let url = reqwest::Url::parse_with_params(&envelope_route, query)?;
        wait_until("target envelope", shared::WAIT_CAP, || {
            let request = http.get(url.clone()).bearer_auth(token);
            async move { request.send().await.is_ok_and(|r| r.status() == StatusCode::OK) }
        })
        .await?;
        let mut envelopes = Vec::new();
        for (base, bucket) in [(base, target), (&harness.seed.base_url, source)] {
            let route = format!("{base}/api/v1/data/blobs/envelope");
            let query = [("bucket", bucket), ("key", key), ("version_id", version)];
            let url = reqwest::Url::parse_with_params(&route, query)?;
            let response = http.get(url).bearer_auth(token).send().await?;
            assert_eq!(response.status(), StatusCode::OK);
            envelopes.push(response.json::<serde_json::Value>().await?);
        }
        let public = |envelope: &serde_json::Value| envelope["context"]["public_key"].clone();
        assert_ne!(public(&envelopes[0]), public(&envelopes[1]));

        // The scoped key opens the target envelope; the first keyed read promotes the pending hash.
        let decode = |value: &serde_json::Value| STANDARD.decode(value.as_str().unwrap());
        let cipher = Envelope::from_bytes(&parameters, &decode(&envelopes[0]["envelope"]["abe"])?)?;
        let context = decode(&envelopes[0]["context"]["bytes"])?;
        let object = aruna_kpabe::envelope::open(&parameters, &scoped, &cipher, &context)?;
        let header = STANDARD.encode(object.as_bytes());
        let row = VersionKey::new(target, key, version.parse::<Ulid>()?).to_bytes()?;
        let content = format!("{base}/api/v1/data/blobs/content");
        let url = reqwest::Url::parse_with_params(&content, query)?;
        for pending in [true, false] {
            let stored = harness
                .joiner
                .context
                .storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: BLOB_VERSIONS_KEYSPACE,
                    key: row.clone().into(),
                    txn_id: None,
                })
                .await;
            let Event::Storage(StorageEvent::ReadResult { value: Some(stored), .. }) = stored else {
                return Err(std::io::Error::other("missing target version").into());
            };
            let state = BlobVersion::from_bytes(&stored)?.state;
            assert_eq!(matches!(state, BlobVersionState::PendingContent { .. }), pending);
            let response = http
                .get(url.clone())
                .bearer_auth(token)
                .header("x-aruna-object-key", &header)
                .send()
                .await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.bytes().await?.as_ref(), body.as_slice());
        }
        let response = http.get(&encryption).bearer_auth(token).send().await?;
        let status: serde_json::Value = response.json().await?;
        assert_eq!(status["unlock"]["state"], "locked");

        let detail = harness
            .get_sync(
                &harness.seed.base_url,
                &harness.seed_token,
                &relationship.id,
            )
            .await?;
        assert_eq!(detail.relationship.status.awaiting_key, 0);
        assert_eq!(detail.relationship.status.last_error, None);
        Ok(())
    }
    .await;

    harness.shutdown().await;
    result
}
