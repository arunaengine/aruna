//! Tests S3 rejections: forged and revoked credentials, encryption headers, protocol errors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextMut;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, ServerSideEncryption};
use shared::{
    S3Credentials, SeedNode, TestResult, create_bearer_token, create_group_http,
    create_s3_credentials, revoke_s3_credentials, run_step, s3_client, s3_client_once,
    spawn_complete_seed,
};

fn service_error_code<T, E>(result: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> Option<String>
where
    E: ProvideErrorMetadata,
{
    result
        .as_ref()
        .err()
        .and_then(|err| err.as_service_error().and_then(|inner| inner.code()))
        .map(ToOwned::to_owned)
}

async fn security_setup(seed: &SeedNode, group_name: &str) -> TestResult<(String, S3Credentials)> {
    let admin_token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let group = create_group_http(&seed.base_url, &admin_token, group_name).await?;
    let credentials = create_s3_credentials(&seed.base_url, &admin_token, &group.group_id).await?;
    Ok((admin_token, credentials))
}

fn client(seed: &SeedNode, credentials: &S3Credentials) -> TestResult<S3Client> {
    let endpoint = seed
        .s3
        .as_ref()
        .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
    Ok(s3_client(endpoint, credentials))
}

fn no_retry_client(seed: &SeedNode, credentials: &S3Credentials) -> TestResult<S3Client> {
    let endpoint = seed
        .s3
        .as_ref()
        .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
    Ok(s3_client_once(endpoint, credentials))
}

/// Runs the security steps on one complete seed; each step owns its group and credentials.
#[tokio::test]
async fn shared_node_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step(
            "forged_credentials_rejected",
            forged_credentials_rejected(&seed),
        )
        .await?;
        run_step("dropped_expect_accepted", dropped_expect_accepted(&seed)).await?;
        run_step(
            "revoked_credentials_rejected",
            revoked_credentials_rejected(&seed),
        )
        .await?;
        run_step("sse_headers_rejected", sse_headers_rejected(&seed)).await?;
        run_step("protocol_errors_mapped", protocol_errors_mapped(&seed)).await?;
        run_step(
            "workspace_credential_writes",
            workspace_credential_writes(&seed),
        )
        .await?;
        run_step("tags_need_head", tags_need_head(&seed)).await?;
        run_step("session_rule_refuses", session_rule_refuses(&seed)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

async fn forged_credentials_rejected(seed: &SeedNode) -> TestResult<()> {
    let (_admin_token, credentials) = security_setup(seed, "s3-sec-forged").await?;

    async {
        // Correct access key, tampered secret -> signature verification fails.
        let tampered = S3Credentials {
            access_key_id: credentials.access_key_id.clone(),
            access_secret: format!("{}tampered", credentials.access_secret),
        };
        let bad_secret = client(seed, &tampered)?.list_buckets().send().await;
        assert_eq!(
            service_error_code(&bad_secret).as_deref(),
            Some("SignatureDoesNotMatch"),
            "tampered secret must be rejected"
        );

        // Unknown access key -> invalid access key id.
        let unknown = S3Credentials {
            access_key_id: "unknown-access-key".into(),
            access_secret: "irrelevant".into(),
        };
        let bad_key = client(seed, &unknown)?.list_buckets().send().await;
        assert_eq!(
            service_error_code(&bad_key).as_deref(),
            Some("InvalidAccessKeyId"),
            "unknown access key must be rejected"
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
}

/// Signs `Expect` as aws-sdk-go v1 does on a retry, then drops it as Envoy does.
#[derive(Debug)]
struct DroppedExpect;

impl Intercept for DroppedExpect {
    fn name(&self) -> &'static str {
        "DroppedExpect"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        context
            .request_mut()
            .headers_mut()
            .insert("expect", "100-continue");
        Ok(())
    }

    fn modify_before_transmit(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        context.request_mut().headers_mut().remove("expect");
        Ok(())
    }
}

async fn dropped_expect_accepted(seed: &SeedNode) -> TestResult<()> {
    let (_admin_token, credentials) = security_setup(seed, "s3-sec-expect").await?;

    async {
        let listed = no_retry_client(seed, &credentials)?
            .list_buckets()
            .customize()
            .interceptor(DroppedExpect)
            .send()
            .await;
        assert!(
            listed.is_ok(),
            "a signed Expect removed by a proxy must still verify: {:?}",
            service_error_code(&listed)
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
}

async fn revoked_credentials_rejected(seed: &SeedNode) -> TestResult<()> {
    let (admin_token, credentials) = security_setup(seed, "s3-sec-revoked").await?;

    async {
        // The credential works before revocation.
        client(seed, &credentials)?.list_buckets().send().await?;

        revoke_s3_credentials(&seed.base_url, &admin_token, &credentials.access_key_id).await?;

        let revoked = client(seed, &credentials)?.list_buckets().send().await;
        assert_eq!(
            service_error_code(&revoked).as_deref(),
            Some("InvalidAccessKeyId"),
            "deleted credential must be denied"
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
}

async fn sse_headers_rejected(seed: &SeedNode) -> TestResult<()> {
    let (_admin_token, credentials) = security_setup(seed, "s3-sec-sse").await?;
    let bucket = "s3-sec-sse";

    async {
        let sse_client = no_retry_client(seed, &credentials)?;
        sse_client.create_bucket().bucket(bucket).send().await?;
        sse_client
            .put_object()
            .bucket(bucket)
            .key("source.txt")
            .body(ByteStream::from_static(b"plain body"))
            .send()
            .await?;

        // SSE-S3 on PutObject into a plain bucket.
        let put_sse = sse_client
            .put_object()
            .bucket(bucket)
            .key("sse.txt")
            .body(ByteStream::from_static(b"body"))
            .server_side_encryption(ServerSideEncryption::Aes256)
            .send()
            .await;
        assert_eq!(
            service_error_code(&put_sse).as_deref(),
            Some("InvalidArgument")
        );

        // SSE-C on PutObject.
        let put_ssec = sse_client
            .put_object()
            .bucket(bucket)
            .key("ssec.txt")
            .body(ByteStream::from_static(b"body"))
            .sse_customer_algorithm("AES256")
            .sse_customer_key("01234567890123456789012345678901")
            .send()
            .await;
        assert_eq!(
            service_error_code(&put_ssec).as_deref(),
            Some("NotImplemented")
        );

        // SSE-C on CreateMultipartUpload.
        let create_ssec = sse_client
            .create_multipart_upload()
            .bucket(bucket)
            .key("mpu.txt")
            .sse_customer_algorithm("AES256")
            .sse_customer_key("01234567890123456789012345678901")
            .send()
            .await;
        assert_eq!(
            service_error_code(&create_ssec).as_deref(),
            Some("NotImplemented")
        );

        // SSE-S3 on CopyObject into a plain bucket.
        let copy_sse = sse_client
            .copy_object()
            .bucket(bucket)
            .key("copy.txt")
            .copy_source(format!("{bucket}/source.txt"))
            .server_side_encryption(ServerSideEncryption::Aes256)
            .send()
            .await;
        assert_eq!(
            service_error_code(&copy_sse).as_deref(),
            Some("InvalidArgument")
        );

        // SSE-C on a read path (GetObject) is rejected, not silently ignored.
        let get_ssec = sse_client
            .get_object()
            .bucket(bucket)
            .key("source.txt")
            .sse_customer_algorithm("AES256")
            .sse_customer_key("01234567890123456789012345678901")
            .send()
            .await;
        assert_eq!(
            service_error_code(&get_ssec).as_deref(),
            Some("NotImplemented")
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
}

async fn protocol_errors_mapped(seed: &SeedNode) -> TestResult<()> {
    let (_admin_token, credentials) = security_setup(seed, "s3-sec-protocol").await?;
    let bucket = "s3-sec-protocol";

    async {
        let client = no_retry_client(seed, &credentials)?;
        client.create_bucket().bucket(bucket).send().await?;

        // Completing a multipart upload with no parts must be a client error.
        let created = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("mpu.txt")
            .send()
            .await?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| std::io::Error::other("missing upload id"))?
            .to_string();
        let empty = client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("mpu.txt")
            .upload_id(&upload_id)
            .multipart_upload(CompletedMultipartUpload::builder().build())
            .send()
            .await;
        assert_eq!(
            service_error_code(&empty).as_deref(),
            Some("InvalidRequest"),
            "completing without parts must be a 4xx, not InternalError"
        );

        // Uploading a part to an unknown upload must be a client error.
        let unknown_part = client
            .upload_part()
            .bucket(bucket)
            .key("mpu.txt")
            .upload_id("01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .part_number(1)
            .body(ByteStream::from_static(b"body"))
            .send()
            .await;
        assert_eq!(
            service_error_code(&unknown_part).as_deref(),
            Some("NoSuchUpload"),
            "unknown upload must be NoSuchUpload"
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
}

// The answer for the tags of a file tells that it exists, so a policy that denies its HEAD
// denies them too, with one answer for a kept and a missing key.
async fn tags_need_head(seed: &SeedNode) -> TestResult<()> {
    let token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let bucket = "s3-sec-tags";
    let group = create_group_http(&seed.base_url, &token, bucket).await?;
    let credentials = create_s3_credentials(&seed.base_url, &token, &group.group_id).await?;
    let client = client(seed, &credentials)?;
    client.create_bucket().bucket(bucket).send().await?;
    client
        .put_object()
        .bucket(bucket)
        .key("kept")
        .body(ByteStream::from_static(b"kept"))
        .send()
        .await?;
    let policies = format!(
        "{}/api/v1/access/policies/group/{}",
        seed.base_url, group.group_id
    );
    for (denied, head_allowed, tags_allowed) in [
        ("s3.HeadObject", false, false),
        ("s3.GetObjectTagging", true, false),
        ("s3.DeleteObject", true, true),
    ] {
        let policy = serde_json::json!({"policies": [{
            "name": "deny-one", "kind": "deny", "enabled": true,
            "expression": format!("operation == '{denied}'"),
        }]});
        let set = reqwest::Client::new().put(&policies).bearer_auth(&token);
        set.json(&policy).send().await?.error_for_status()?;
        let head = client.head_object().bucket(bucket).key("kept").send().await;
        assert_eq!(head.is_ok(), head_allowed, "{denied}");
        for (key, found) in [("kept", None), ("missing", Some("NoSuchKey"))] {
            let expected = if tags_allowed {
                found
            } else {
                Some("AccessDenied")
            };
            let tags = client.get_object_tagging().bucket(bucket).key(key);
            let code = service_error_code(&tags.send().await);
            assert_eq!(code.as_deref(), expected, "{denied} {key}");
        }
    }
    Ok(())
}

// A rule about sessions holds for the key a session made, in single and in bulk requests. The
// same key without a session, as every key from before is stored, keeps its rights.
async fn session_rule_refuses(seed: &SeedNode) -> TestResult<()> {
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::USER_ACCESS_KEYSPACE;
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    use aruna_ops_data::s3::access::get::GetAccessOperation;
    use aws_sdk_s3::types::{Delete, ObjectIdentifier};

    let bucket = "s3-sec-session";
    let (token, credentials) = security_setup(seed, bucket).await?;
    let client = client(seed, &credentials)?;
    client.create_bucket().bucket(bucket).send().await?;
    let stored = GetAccessOperation::new(credentials.access_key_id.clone());
    let mut access = aruna_runner::driver::drive(stored, seed.context.as_ref()).await?;
    assert_eq!(access.session, None, "this token names no session");
    let policies = format!(
        "{}/api/v1/access/policies/group/{}",
        seed.base_url, access.group_id
    );
    let policy = serde_json::json!({"policies": [{
        "name": "assistant-reads", "kind": "deny", "enabled": true,
        "expression": "permission == 'write' && request.session.kind == 'assistant'",
    }]});
    let set = reqwest::Client::new().put(&policies).bearer_auth(&token);
    set.json(&policy).send().await?.error_for_status()?;

    for refused in [false, true] {
        if refused {
            access.session = Some(SessionRef {
                sid: ulid::Ulid::generate().to_string(),
                kind: SessionKind::Assistant,
                name: None,
                via: None,
            });
            let write = StorageEffect::Write {
                key_space: USER_ACCESS_KEYSPACE,
                key: access.access_key.as_bytes().into(),
                value: access.to_bytes()?.into(),
                txn_id: None,
            };
            let storage = &seed.context.storage_handle;
            storage.send_storage_effect(write).await;
        }
        let expected = refused.then_some("AccessDenied");
        let body = ByteStream::from_static(b"kept");
        let put = client.put_object().bucket(bucket).key("kept").body(body);
        let code = service_error_code(&put.send().await);
        assert_eq!(code.as_deref(), expected, "one write");
        let get = client.get_object().bucket(bucket).key("kept").send().await;
        assert!(get.is_ok(), "the rule is about writes only");
        let object = ObjectIdentifier::builder().key("other").build()?;
        let delete = Delete::builder().objects(object).build()?;
        let bulk = client.delete_objects().bucket(bucket).delete(delete);
        let output = bulk.send().await?;
        let codes: Vec<_> = output.errors().iter().map(|error| error.code()).collect();
        assert_eq!(codes, Vec::from_iter(expected.map(Some)), "a bulk delete");
    }
    Ok(())
}

// The credential a batch run inside its bucket gets reads and writes that bucket through the
// gateway's own S3 auth path, and nothing else.
async fn workspace_credential_writes(seed: &SeedNode) -> TestResult<()> {
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::input::{ComputeResources, ExecutionSpec, JobPayload};
    use aruna_core::structs::execution::job::local::{JobRecord, WorkspaceMode};
    use aruna_ops_work::jobs::workflow::credential::{MintCredentialOperation, RunIdentity};
    use aruna_runner::driver::drive;

    async {
        let bearer = create_bearer_token(
            seed.context.as_ref(),
            seed.user_id,
            seed.realm_id,
            seed.capabilities.clone(),
        )
        .await?;
        let group = create_group_http(&seed.base_url, &bearer, "workspace-credential").await?;
        let owner = create_s3_credentials(&seed.base_url, &bearer, &group.group_id).await?;
        let owner = client(seed, &owner)?;
        for bucket in ["ws-run", "ws-other"] {
            owner.create_bucket().bucket(bucket).send().await?;
        }
        let spec = ExecutionSpec {
            group_id: ulid::Ulid::from_string(&group.group_id)?,
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".to_string(),
            entrypoint: None,
            command: vec!["true".to_string()],
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            target_node_id: None,
            table_job: None,
        };
        let node_id = seed.net.node_id();
        let mut record = JobRecord::new(
            JobId::from_bytes([0x5A; 16]),
            JobPayload::Execution(spec.clone()),
            seed.user_id,
            node_id,
            1,
            1,
            None,
        );
        record.workspace_mode = WorkspaceMode::Existing;
        record.workspace_bucket = Some("ws-run".to_string());
        let context = seed.context.as_ref();
        let realm_id = context.serving_realm(record.created_by.realm_id);
        let run = RunIdentity::new(&spec, &record, realm_id, node_id);
        let key = (context.net_handle.as_ref()).map(|net| net.credential_encryption_key());
        let secret = (key, std::time::SystemTime::now());
        let job = (&spec, &record);
        let mint = MintCredentialOperation::workspace(job, run, ("ws-run", None), secret);
        let minted = drive(mint, context)
            .await
            .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
        let run = client(
            seed,
            &S3Credentials {
                access_key_id: minted.access_key,
                access_secret: minted.secret,
            },
        )?;

        run.put_object()
            .bucket("ws-run")
            .key("probe/probe.txt")
            .body(ByteStream::from_static(b"probe"))
            .send()
            .await?;
        let listed = run.list_objects_v2().bucket("ws-run").send().await?;
        let keys: Vec<_> = listed.contents().iter().filter_map(|o| o.key()).collect();
        assert_eq!(keys, ["probe/probe.txt"]);
        let read = run
            .get_object()
            .bucket("ws-run")
            .key("probe/probe.txt")
            .send()
            .await?;
        assert_eq!(read.body.collect().await?.into_bytes().as_ref(), b"probe");

        let other = run
            .put_object()
            .bucket("ws-other")
            .key("probe.txt")
            .body(ByteStream::from_static(b"probe"))
            .send()
            .await;
        assert_eq!(service_error_code(&other).as_deref(), Some("AccessDenied"));
        Ok(())
    }
    .await
}
