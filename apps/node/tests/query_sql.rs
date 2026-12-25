//! Tests SQL and file inspection end to end on one node: real query worker processes reading
//! through the loopback S3 listener, caller isolation, the inline cap and fenced result expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use std::sync::Arc;

use aruna_core::query::{
    FileCompression, FileFormat, GrantOwner, InputFile, IntentState, QueryCredentialRegistrar,
    QueryError, QueryGrant, QueryRunner, QueryTask, ReadReach, ReadScope, ResultIntent,
    ResultScope, WorkClass,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::bucket::metadata::ReadIncarnationOperation;
use aruna_ops_data::transfer::result_expiry::{ExpireResultsOperation, OpenIntentOperation};
use aruna_ops_identity::auth::error::token_grant;
use aruna_query::supervisor::{QuerySupervisor, SupervisorConfig};
use aruna_runner::driver::drive;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use reqwest::StatusCode;
use serde_json::{Value, json};
use shared::{
    S3Credentials, SeedNode, TestResult, create_bearer_token, create_group_http,
    create_s3_credentials, run_step, s3_client, spawn_complete_seed,
};
use ulid::Ulid;

const BUCKET: &str = "querydata";
const SAMPLES: &str = "id,species\n1,E. coli\n2,B. subtilis\n3,E. coli\n";
const MORE: &str = "{\"id\":4,\"species\":\"S. aureus\"}\n{\"id\":5,\"species\":\"E. coli\"}\n";

struct Tenant {
    token: String,
    group_id: String,
    s3: S3Client,
}

async fn tenant(seed: &SeedNode) -> TestResult<Tenant> {
    let token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let group = create_group_http(&seed.base_url, &token, "query-tenant").await?;
    let credentials = create_s3_credentials(&seed.base_url, &token, &group.group_id).await?;
    let endpoint = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
    let s3 = s3_client(endpoint, &credentials);
    s3.create_bucket().bucket(BUCKET).send().await?;
    for (key, body) in [("runs/a.csv", SAMPLES), ("runs/b.jsonl", MORE)] {
        let body = ByteStream::from(body.as_bytes().to_vec());
        s3.put_object()
            .bucket(BUCKET)
            .key(key)
            .body(body)
            .send()
            .await?;
    }
    Ok(Tenant {
        token,
        group_id: group.group_id,
        s3,
    })
}

async fn post(
    seed: &SeedNode,
    token: &str,
    path: &str,
    body: Value,
) -> TestResult<(StatusCode, Value)> {
    let response = reqwest::Client::new()
        .post(format!("{}/api/v1{path}", seed.base_url))
        .bearer_auth(token)
        .json(&body)
        .send()
        .await?;
    let status = response.status();
    Ok((status, response.json().await.unwrap_or(Value::Null)))
}

fn sql(text: &str) -> Value {
    json!({
        "sql": text,
        "tables": { "samples": { "key": "runs/a.csv" }, "more": { "key": "runs/b.jsonl" } }
    })
}

/// Runs the query steps on one complete seed and one tenant bucket.
#[tokio::test]
async fn query_node_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        let tenant = tenant(&seed).await?;
        run_step("inspect_reads_file", inspect_reads_file(&seed, &tenant)).await?;
        run_step("sql_joins_files", sql_joins_files(&seed, &tenant)).await?;
        run_step("writes_are_refused", writes_are_refused(&seed, &tenant)).await?;
        run_step("other_users_refused", other_users_refused(&seed)).await?;
        run_step("inline_cap_holds", inline_cap_holds(&seed, &tenant)).await?;
        run_step(
            "results_expire_exactly",
            results_expire_exactly(&seed, &tenant),
        )
        .await?;
        run_step("late_upload_refused", late_upload_refused(&seed, &tenant)).await?;
        run_step("node_grants_read", node_grants_read(&seed, &tenant)).await?;
        run_step("large_results_stream", large_results_stream(&seed, &tenant)).await?;
        run_step(
            "worker_death_tolerated",
            worker_death_tolerated(&seed, &tenant),
        )
        .await?;
        run_step(
            "locked_buckets_refused",
            locked_buckets_refused(&seed, &tenant),
        )
        .await?;
        run_step(
            "policies_deny_queries",
            policies_deny_queries(&seed, &tenant),
        )
        .await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

async fn inspect_reads_file(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let response = reqwest::Client::new()
        .get(format!(
            "{}/api/v1/data/buckets/{BUCKET}/objects/inspect",
            seed.base_url
        ))
        .query(&[("key", "runs/a.csv"), ("rows", "2")])
        .bearer_auth(&tenant.token)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let report: Value = response.json().await?;
    assert_eq!(report["format"], "csv");
    assert_eq!(report["columns"][1]["name"], "species");
    assert_eq!(report["rows"].as_array().map(Vec::len), Some(2));
    // Every query worker's credential is revoked once its process ends.
    assert_eq!(seed.query()?.keys.live_count(), 0);
    Ok(())
}

async fn sql_joins_files(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let text = "SELECT species, count(*) AS n FROM (SELECT species FROM samples UNION ALL \
                SELECT species FROM more) GROUP BY species ORDER BY n DESC, species";
    let path = format!("/data/buckets/{BUCKET}/sql");
    let (status, answer) = post(seed, &tenant.token, &path, sql(text)).await?;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["rows"][0], json!({ "species": "E. coli", "n": 3 }));
    assert_eq!(answer["truncated"], false);
    Ok(())
}

async fn writes_are_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/data/buckets/{BUCKET}/sql");
    for text in [
        "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION 'file:///etc/passwd'",
        "COPY (SELECT 1) TO 'file:///tmp/out.csv'",
        "SELECT * FROM 'file:///etc/passwd'",
    ] {
        let (status, answer) = post(seed, &tenant.token, &path, sql(text)).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}: {answer}");
    }
    Ok(())
}

async fn other_users_refused(seed: &SeedNode) -> TestResult<()> {
    // A user outside the tenant group reaches nothing of it, never as Everyone.
    let stranger = UserId::local(Ulid::generate(), seed.realm_id);
    let token = create_bearer_token(
        seed.context.as_ref(),
        stranger,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let path = format!("/data/buckets/{BUCKET}/sql");
    let (status, _) = post(seed, &token, &path, sql("SELECT * FROM samples")).await?;
    assert!(
        matches!(status, StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED),
        "{status}"
    );
    Ok(())
}

async fn inline_cap_holds(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/data/buckets/{BUCKET}/sql");
    let mut body = sql("SELECT * FROM samples ORDER BY id");
    body["inline_max_bytes"] = json!(40);
    let (status, answer) = post(seed, &tenant.token, &path, body.clone()).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["truncated"], true);
    assert!(answer["row_count"].as_u64() < Some(3));
    body["strict_inline"] = json!(true);
    let (status, _) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    Ok(())
}

async fn results_expire_exactly(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/data/buckets/{BUCKET}/sql");
    let mut body = sql("SELECT * FROM samples");
    body["output"] = json!({ "bucket": BUCKET, "format": "parquet" });
    let (status, stored) = post(seed, &tenant.token, &path, body.clone()).await?;
    assert_eq!(status, StatusCode::OK, "{stored}");
    let key = stored["key"].as_str().ok_or("no result key")?.to_string();
    let expires_at_ms = stored["expires_at_ms"].as_u64().ok_or("no expiry")?;
    assert!(key.starts_with("_query_results/"));

    // A key with history is never a result key.
    body["output"]["key"] = json!("runs/a.csv");
    let (status, refused) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{refused}");

    // A later object at the result's key outlives the result's expiry.
    let result = tenant
        .s3
        .head_object()
        .bucket(BUCKET)
        .key(&key)
        .send()
        .await?;
    let result_version = result.version_id().ok_or("no version")?.to_string();
    let later = ByteStream::from(b"later".to_vec());
    tenant
        .s3
        .put_object()
        .bucket(BUCKET)
        .key(&key)
        .body(later)
        .send()
        .await?;
    let sweep =
        ExpireResultsOperation::new(expires_at_ms, (seed.realm_id, seed.net.node_id()), None);
    let outcome = drive(sweep, seed.context.as_ref()).await?;
    assert_eq!(outcome.expired, 1);
    let current = tenant
        .s3
        .get_object()
        .bucket(BUCKET)
        .key(&key)
        .send()
        .await?;
    assert_eq!(
        current.body.collect().await?.into_bytes().as_ref(),
        b"later"
    );
    let gone = (tenant.s3.get_object().bucket(BUCKET).key(&key))
        .version_id(&result_version)
        .send()
        .await;
    let code = gone
        .as_ref()
        .err()
        .and_then(|error| error.as_service_error()?.code());
    assert!(
        matches!(code, Some("NoSuchVersion" | "NoSuchKey")),
        "{code:?}"
    );
    Ok(())
}

async fn late_upload_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // The sweep closes an intent before anything published under it; an upload that comes
    // afterwards fails its fence instead of leaving an orphaned result.
    let group_id = Ulid::from_string(&tenant.group_id)?;
    let intent = ResultIntent {
        state: IntentState::Open,
        group_id,
        bucket: BUCKET.to_string(),
        key: "_query_results/late.csv".to_string(),
        query_id: Ulid::generate(),
    };
    let open = OpenIntentOperation::new(1, intent.clone());
    let intent_key = open.key().to_vec();
    drive(open, seed.context.as_ref()).await?;
    let sweep = ExpireResultsOperation::new(1, (seed.realm_id, seed.net.node_id()), None);
    drive(sweep, seed.context.as_ref()).await?;
    let incarnation = drive(ReadIncarnationOperation::new(BUCKET), seed.context.as_ref()).await?;
    let credential = seed.query()?.keys.register(QueryGrant {
        auth: AuthContext::new(seed.user_id, seed.realm_id),
        reads: Vec::new(),
        write: Some(ResultScope {
            group_id,
            bucket: BUCKET.to_string(),
            incarnation,
            key: intent.key.clone(),
            query_id: intent.query_id,
            intent: Some(intent.fence(intent_key)?),
        }),
        expires_at_ms: u64::MAX,
        owner: GrantOwner::Caller(token_grant(&tenant.token)?),
    });
    let worker = s3_client(
        &seed.query()?.endpoint,
        &S3Credentials {
            access_key_id: credential.access_key.clone(),
            access_secret: credential.secret.clone(),
        },
    );
    let late = ByteStream::from(b"id\n1\n".to_vec());
    let put = worker
        .put_object()
        .bucket(BUCKET)
        .key(&intent.key)
        .body(late)
        .send()
        .await;
    let code = put
        .as_ref()
        .err()
        .and_then(|error| error.as_service_error()?.code());
    assert_eq!(code, Some("PreconditionFailed"));
    // Query credentials are refused by the public S3 listener.
    let public = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
    let outside = s3_client(
        public,
        &S3Credentials {
            access_key_id: credential.access_key.clone(),
            access_secret: credential.secret,
        },
    );
    let listed = outside.list_objects_v2().bucket(BUCKET).send().await;
    assert!(listed.is_err());
    seed.query()?.keys.revoke(&credential.access_key);
    Ok(())
}

async fn node_grants_read(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // The node's own collection grant reads its scope for no user, and nothing else: no
    // other key, no write, and not through the public listener.
    let group_id = tenant.group_id.parse::<Ulid>()?;
    let incarnation = drive(ReadIncarnationOperation::new(BUCKET), seed.context.as_ref()).await?;
    let nobody = UserId::nil(seed.realm_id);
    let credential = seed.query()?.keys.register(QueryGrant {
        auth: AuthContext::new(nobody, seed.realm_id),
        reads: vec![ReadScope {
            group_id,
            bucket: BUCKET.to_string(),
            incarnation,
            reach: ReadReach::File("runs/a.csv".to_string()),
        }],
        write: None,
        expires_at_ms: u64::MAX,
        owner: GrantOwner::Node,
    });
    let keys = S3Credentials {
        access_key_id: credential.access_key.clone(),
        access_secret: credential.secret.clone(),
    };
    let worker = s3_client(&seed.query()?.endpoint, &keys);
    let read = worker
        .get_object()
        .bucket(BUCKET)
        .key("runs/a.csv")
        .send()
        .await?;
    assert_eq!(
        read.body.collect().await?.into_bytes().as_ref(),
        SAMPLES.as_bytes()
    );
    let other = worker
        .get_object()
        .bucket(BUCKET)
        .key("runs/b.jsonl")
        .send()
        .await;
    assert!(other.is_err());
    let body = ByteStream::from(b"x".to_vec());
    let write = worker
        .put_object()
        .bucket(BUCKET)
        .key("runs/a.csv")
        .body(body)
        .send()
        .await;
    assert!(write.is_err());
    let public = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
    let outside = s3_client(public, &keys);
    assert!(
        outside
            .get_object()
            .bucket(BUCKET)
            .key("runs/a.csv")
            .send()
            .await
            .is_err()
    );
    seed.query()?.keys.revoke(&credential.access_key);
    Ok(())
}

async fn large_results_stream(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // A result past the worker's upload buffer goes up as a fenced multipart upload.
    let path = format!("/data/buckets/{BUCKET}/sql");
    let body = json!({
        "sql": "SELECT value, value * 2 AS twice FROM generate_series(1, 2000000)",
        "tables": {},
        "output": { "bucket": BUCKET, "format": "csv" }
    });
    let (status, stored) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::OK, "{stored}");
    assert_eq!(stored["row_count"], 2_000_000);
    let key = stored["key"].as_str().ok_or("no result key")?;
    let head = tenant
        .s3
        .head_object()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await?;
    assert_eq!(head.content_length(), stored["bytes"].as_i64());
    assert!(stored["bytes"].as_u64() > Some(20 << 20));
    Ok(())
}

async fn worker_death_tolerated(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // A worker past its resident limit is ended by its watchdog; the node keeps serving.
    let workers = seed.query()?;
    let spill = tempfile::tempdir()?;
    let mut config = SupervisorConfig::server(
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_aruna")),
        workers.endpoint.endpoint_url.clone(),
        spill.path().join("spill"),
    );
    config.headroom_bytes = 0;
    for limits in config.classes.values_mut() {
        limits.memory_bytes = 1 << 20;
    }
    let tiny = QuerySupervisor::new(config, Arc::new(workers.keys.clone()));
    let group_id = Ulid::from_string(&tenant.group_id)?;
    let incarnation = drive(ReadIncarnationOperation::new(BUCKET), seed.context.as_ref()).await?;
    let grant = QueryGrant {
        auth: AuthContext::new(seed.user_id, seed.realm_id),
        reads: vec![ReadScope {
            group_id,
            bucket: BUCKET.to_string(),
            incarnation,
            reach: ReadReach::File("runs/a.csv".to_string()),
        }],
        write: None,
        expires_at_ms: u64::MAX,
        owner: GrantOwner::Caller(token_grant(&tenant.token)?),
    };
    let task = QueryTask::Inspect {
        file: InputFile {
            bucket: BUCKET.to_string(),
            key: "runs/a.csv".to_string(),
            version_id: None,
            format: FileFormat::Csv,
            compression: FileCompression::None,
        },
        offset: 0,
        rows: 1,
    };
    let ended = tiny.run(WorkClass::Interactive, grant, task).await;
    assert!(
        matches!(&ended, Err(QueryError::Failed(reason)) if reason.contains("memory")),
        "{ended:?}"
    );
    assert_eq!(workers.keys.live_count(), 0);
    inspect_reads_file(seed, tenant).await
}

async fn locked_buckets_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let locked = "querylocked";
    tenant.s3.create_bucket().bucket(locked).send().await?;
    let body = ByteStream::from(SAMPLES.as_bytes().to_vec());
    tenant
        .s3
        .put_object()
        .bucket(locked)
        .key("a.csv")
        .body(body)
        .send()
        .await?;
    let client = reqwest::Client::new();
    let private = aruna_core::compute::SecretBytes::new(vec![7; 32]);
    let public =
        aruna_core::structs::storage::encryption::public_key_of(&private).ok_or("no public key")?;
    let key = json!({"key_id": "query-client", "public_key": STANDARD.encode(public), "has_recovery": true});
    let response = (client.post(format!("{}/api/v1/access/users/me/keys", seed.base_url)))
        .bearer_auth(&tenant.token)
        .json(&key)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let encryption = format!(
        "{}/api/v1/data/buckets/{locked}/storage/encryption",
        seed.base_url
    );
    let response = (client.put(&encryption).bearer_auth(&tenant.token))
        .json(&json!({"mode": "vault_locked", "expected_generation": 0}))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);

    let inspect = (client.get(format!(
        "{}/api/v1/data/buckets/{locked}/objects/inspect",
        seed.base_url
    )))
    .query(&[("key", "a.csv")])
    .bearer_auth(&tenant.token)
    .send()
    .await?;
    assert_eq!(inspect.status(), StatusCode::FORBIDDEN);
    let path = format!("/data/buckets/{locked}/sql");
    let body = json!({"sql": "SELECT * FROM t", "tables": {"t": {"key": "a.csv"}}});
    let (status, answer) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(answer["code"], "bucket_locked");
    // A table source is refused the same way, before any catalog read, and so is a table
    // inspection.
    let body = json!({"sql": "SELECT * FROM t", "tables": {"t": {"table": "ns.t"}}});
    let (status, answer) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(answer["code"], "bucket_locked");
    let table = format!(
        "{}/api/v1/data/buckets/{locked}/tables/ns/t/inspect",
        seed.base_url
    );
    let inspect = client.get(table).bearer_auth(&tenant.token).send().await?;
    assert_eq!(inspect.status(), StatusCode::FORBIDDEN);
    let answer: Value = inspect.json().await?;
    assert_eq!(answer["code"], "bucket_locked");
    Ok(())
}

async fn set_policies(seed: &SeedNode, tenant: &Tenant, policies: Value) -> TestResult<()> {
    let url = format!(
        "{}/api/v1/access/policies/group/{}",
        seed.base_url, tenant.group_id
    );
    let response = (reqwest::Client::new().put(&url).bearer_auth(&tenant.token))
        .json(&json!({ "policies": policies }))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(())
}

async fn policies_deny_queries(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/data/buckets/{BUCKET}/sql");
    // Denied at admission: the node refuses before any worker starts.
    let admission = json!([{"name": "no-samples", "kind": "deny", "enabled": true,
        "expression": "operation == 'rest' && path.endsWith('runs/a.csv')"}]);
    set_policies(seed, tenant, admission).await?;
    let (status, _) = post(seed, &tenant.token, &path, sql("SELECT * FROM samples")).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Denied only at the object read: one refused input fails the whole query, never a part.
    let read = json!([{"name": "no-more", "kind": "deny", "enabled": true,
        "expression": "operation == 's3.GetObject' && path.endsWith('runs/b.jsonl')"}]);
    set_policies(seed, tenant, read).await?;
    let text = "SELECT species FROM samples UNION ALL SELECT species FROM more";
    let (status, answer) = post(seed, &tenant.token, &path, sql(text)).await?;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    assert!(answer.get("rows").is_none());
    let alone =
        json!({"sql": "SELECT * FROM samples", "tables": {"samples": {"key": "runs/a.csv"}}});
    let (status, _) = post(seed, &tenant.token, &path, alone).await?;
    assert_eq!(status, StatusCode::OK);
    set_policies(seed, tenant, json!([])).await
}
