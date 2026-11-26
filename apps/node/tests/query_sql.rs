//! Tests SQL and file inspection end to end on one node: real query worker processes reading
//! through the loopback S3 listener, caller isolation, the inline cap and fenced result expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_core::query::{
    IntentState, QueryCredentialRegistrar, QueryGrant, ResultIntent, ResultScope,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::bucket::metadata::ReadIncarnationOperation;
use aruna_ops_data::transfer::result_expiry::{ExpireResultsOperation, OpenIntentOperation};
use aruna_runner::driver::drive;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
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
    let (status, _) = post(seed, &tenant.token, &path, body).await?;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);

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
    let sweep = ExpireResultsOperation::new(expires_at_ms, seed.realm_id, seed.net.node_id());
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
    let sweep = ExpireResultsOperation::new(1, seed.realm_id, seed.net.node_id());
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
        issued_at_ms: aruna_core::time::unix_timestamp_millis(),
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
