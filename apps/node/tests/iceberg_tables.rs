//! Tests table buckets end to end on one node: the REST routes, the Iceberg REST catalog as a
//! client speaks it, the S3 writes the table layout allows, and the refusals around them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_core::user::id::UserId;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shared::{
    SeedNode, TestResult, create_bearer_token, create_group_http, create_s3_credentials, run_step,
    s3_client, spawn_complete_seed,
};
use ulid::Ulid;

const LAKE: &str = "lake";
const CATALOG: &str = "/iceberg/v1/lake";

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
    let group = create_group_http(&seed.base_url, &token, "table-tenant").await?;
    let credentials = create_s3_credentials(&seed.base_url, &token, &group.group_id).await?;
    let endpoint = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
    Ok(Tenant {
        token,
        group_id: group.group_id,
        s3: s3_client(endpoint, &credentials),
    })
}

/// Sends `body` to `path` below the node's base URL and returns the status and JSON answer.
async fn call(
    seed: &SeedNode,
    token: &str,
    (method, path): (Method, &str),
    body: Option<Value>,
) -> TestResult<(StatusCode, Value)> {
    let request = reqwest::Client::new()
        .request(method, format!("{}{path}", seed.base_url))
        .bearer_auth(token);
    let request = match body {
        Some(body) => request.json(&body),
        None => request,
    };
    let response = request.send().await?;
    let status = response.status();
    Ok((status, response.json().await.unwrap_or(Value::Null)))
}

fn schema() -> Value {
    json!({ "type": "struct", "schema-id": 0, "fields": [
        { "id": 1, "name": "id", "required": true, "type": "long" },
        { "id": 2, "name": "site", "required": false, "type": "string" }
    ]})
}

/// Runs the table bucket steps in order on one complete seed.
#[tokio::test]
async fn table_bucket_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        let tenant = tenant(&seed).await?;
        run_step("buckets_are_created", buckets_are_created(&seed, &tenant)).await?;
        run_step(
            "config_names_endpoints",
            config_names_endpoints(&seed, &tenant),
        )
        .await?;
        run_step("namespaces_live_once", namespaces_live_once(&seed, &tenant)).await?;
        let location = tables_are_created(&seed, &tenant).await?;
        run_step("s3_writes_confined", s3_writes_confined(&tenant, &location)).await?;
        run_step("commits_move_pointer", commits_move_pointer(&seed, &tenant)).await?;
        run_step("strangers_are_refused", strangers_are_refused(&seed)).await?;
        run_step("locking_is_refused", locking_is_refused(&seed, &tenant)).await?;
        run_step(
            "drops_empty_namespaces",
            drops_empty_namespaces(&seed, &tenant),
        )
        .await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

async fn buckets_are_created(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/api/v1/data/groups/{}/table-buckets", tenant.group_id);
    let body = json!({ "name": LAKE });
    let (status, created) = call(
        seed,
        &tenant.token,
        (Method::POST, &path),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["name"], LAKE);
    let (status, _) = call(seed, &tenant.token, (Method::POST, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, page) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["buckets"][0]["name"], LAKE);
    // An ordinary bucket of the group is no table bucket and names no warehouse.
    tenant.s3.create_bucket().bucket("plain").send().await?;
    let (status, page) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(
        page["buckets"].as_array().map(Vec::len),
        Some(1),
        "{status}"
    );
    let plain = "/iceberg/v1/config?warehouse=plain";
    let (status, error) = call(seed, &tenant.token, (Method::GET, plain), None).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["error"]["type"], "BadRequestException");
    Ok(())
}

async fn config_names_endpoints(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("/iceberg/v1/config?warehouse={LAKE}");
    let (status, config) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::OK, "{config}");
    assert_eq!(config["overrides"]["prefix"], LAKE);
    let endpoints = config["endpoints"].as_array().ok_or("no endpoints")?;
    assert!(endpoints.contains(&json!(
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"
    )));
    // Credentials are never vended and tokens never minted here.
    assert!(
        !endpoints
            .iter()
            .any(|endpoint| endpoint.to_string().contains("credentials"))
    );
    let (status, _) = call(seed, "", (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    Ok(())
}

async fn namespaces_live_once(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("{CATALOG}/namespaces");
    let body = json!({ "namespace": ["sensors"], "properties": { "owner": "lab" } });
    let (status, created) = call(
        seed,
        &tenant.token,
        (Method::POST, &path),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{created}");
    let (status, error) = call(seed, &tenant.token, (Method::POST, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"]["type"], "AlreadyExistsException");
    let nested = json!({ "namespace": ["a", "b"] });
    let (status, _) = call(seed, &tenant.token, (Method::POST, &path), Some(nested)).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (_, listed) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(listed["namespaces"], json!([["sensors"]]));
    let one = format!("{path}/sensors");
    let (_, loaded) = call(seed, &tenant.token, (Method::GET, &one), None).await?;
    assert_eq!(loaded["properties"]["owner"], "lab");
    let (status, _) = call(seed, &tenant.token, (Method::HEAD, &one), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(
        seed,
        &tenant.token,
        (Method::HEAD, &format!("{path}/none")),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

/// Creates `sensors.readings` and returns its server-chosen location.
async fn tables_are_created(seed: &SeedNode, tenant: &Tenant) -> TestResult<String> {
    let path = format!("{CATALOG}/namespaces/sensors/tables");
    for refused in [
        json!({ "name": "readings", "schema": schema(), "stage-create": true }),
        json!({ "name": "readings", "schema": schema(), "location": "s3://lake/elsewhere" }),
        json!({ "name": "Readings", "schema": schema() }),
    ] {
        let (status, error) =
            call(seed, &tenant.token, (Method::POST, &path), Some(refused)).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    }
    let body = json!({ "name": "readings", "schema": schema() });
    let (status, created) = call(
        seed,
        &tenant.token,
        (Method::POST, &path),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{created}");
    let location = created["metadata"]["location"]
        .as_str()
        .ok_or("no location")?
        .to_string();
    assert!(
        location.starts_with("s3://lake/_tables/sensors/readings/"),
        "{location}"
    );
    let metadata = created["metadata-location"]
        .as_str()
        .ok_or("no metadata location")?;
    assert!(
        metadata.starts_with(&format!("{location}/metadata/00000-")),
        "{metadata}"
    );
    let (status, error) = call(seed, &tenant.token, (Method::POST, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    let missing = format!("{CATALOG}/namespaces/none/tables");
    let body = json!({ "name": "readings", "schema": schema() });
    let (status, _) = call(seed, &tenant.token, (Method::POST, &missing), Some(body)).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, listed) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(
        listed["identifiers"],
        json!([{ "namespace": ["sensors"], "name": "readings" }])
    );
    let (status, loaded) = call(
        seed,
        &tenant.token,
        (Method::GET, &format!("{path}/readings")),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(loaded["metadata-location"], created["metadata-location"]);
    Ok(location)
}

async fn s3_writes_confined(tenant: &Tenant, location: &str) -> TestResult<()> {
    let root = location.strip_prefix("s3://lake/").ok_or("no table root")?;
    let put = |key: String| {
        let body = ByteStream::from(b"PAR1".to_vec());
        tenant
            .s3
            .put_object()
            .bucket(LAKE)
            .key(key)
            .body(body)
            .send()
    };
    // A new table file is written once; a second write of its key is refused.
    put(format!("{root}/data/part-0.parquet")).await?;
    let again = put(format!("{root}/data/part-0.parquet")).await;
    let code = again
        .err()
        .and_then(|error| error.code().map(str::to_string));
    assert_eq!(code.as_deref(), Some("PreconditionFailed"));
    for key in [
        "_tables/sensors/readings/pointer.json".to_string(),
        "_tables/sensors/_namespace.json".to_string(),
        "loose.csv".to_string(),
        format!("{root}/other/x"),
    ] {
        let refused = put(key.clone()).await;
        let code = refused
            .err()
            .and_then(|error| error.code().map(str::to_string));
        assert_eq!(code.as_deref(), Some("AccessDenied"), "{key}");
    }
    let delete = tenant
        .s3
        .delete_object()
        .bucket(LAKE)
        .key(format!("{root}/data/part-0.parquet"));
    let code = delete
        .send()
        .await
        .err()
        .and_then(|error| error.code().map(str::to_string));
    assert_eq!(code.as_deref(), Some("AccessDenied"));
    Ok(())
}

async fn commits_move_pointer(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let path = format!("{CATALOG}/namespaces/sensors/tables/readings");
    let commit = json!({
        "requirements": [{ "type": "assert-current-schema-id", "current-schema-id": 0 }],
        "updates": [{ "action": "set-properties", "updates": { "quality": "raw" } }]
    });
    let (status, committed) =
        call(seed, &tenant.token, (Method::POST, &path), Some(commit)).await?;
    assert_eq!(status, StatusCode::OK, "{committed}");
    let location = committed["metadata-location"]
        .as_str()
        .ok_or("no location")?;
    assert!(location.contains("/metadata/00001-"), "{location}");
    assert_eq!(committed["metadata"]["properties"]["quality"], "raw");
    let (_, loaded) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(loaded["metadata-location"], committed["metadata-location"]);

    let stale = json!({
        "requirements": [{ "type": "assert-current-schema-id", "current-schema-id": 5 }],
        "updates": []
    });
    let (status, error) = call(seed, &tenant.token, (Method::POST, &path), Some(stale)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["error"]["type"], "CommitFailedException");
    let moved = json!({ "updates": [{ "action": "set-location", "location": "s3://other/t" }] });
    let (status, _) = call(seed, &tenant.token, (Method::POST, &path), Some(moved)).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    Ok(())
}

async fn strangers_are_refused(seed: &SeedNode) -> TestResult<()> {
    let stranger = UserId::local(Ulid::generate(), seed.realm_id);
    let token = create_bearer_token(
        seed.context.as_ref(),
        stranger,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    for (method, path) in [
        (
            Method::GET,
            format!("{CATALOG}/namespaces/sensors/tables/readings"),
        ),
        (
            Method::POST,
            format!("{CATALOG}/namespaces/sensors/tables/readings"),
        ),
        (Method::GET, format!("{CATALOG}/namespaces")),
    ] {
        let body = (method == Method::POST).then(|| json!({ "updates": [] }));
        let (status, _) = call(seed, &token, (method, &path), body).await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
    Ok(())
}

async fn locking_is_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let private = aruna_core::compute::SecretBytes::new(vec![9; 32]);
    let public =
        aruna_core::structs::storage::encryption::public_key_of(&private).ok_or("no public key")?;
    let public = STANDARD.encode(public);
    let key = json!({ "key_id": "table-client", "public_key": public, "has_recovery": true });
    let path = "/api/v1/access/users/me/keys";
    let (status, _) = call(seed, &tenant.token, (Method::POST, path), Some(key)).await?;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/api/v1/data/buckets/{LAKE}/storage/encryption");
    let body = json!({ "mode": "vault_locked", "expected_generation": 0 });
    let (status, error) = call(seed, &tenant.token, (Method::PUT, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    Ok(())
}

async fn drops_empty_namespaces(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // A purge never takes a live table's files: only the whole bucket, once no namespace is left.
    let purge = "/api/v1/data/storage/purge/jobs";
    for scope in [
        json!({ "kind": "prefix", "bucket": LAKE, "prefix": "_tables/" }),
        json!({ "kind": "bucket", "bucket": LAKE }),
    ] {
        let body = json!({ "scope": scope });
        let (status, error) = call(seed, &tenant.token, (Method::POST, purge), Some(body)).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{error}");
    }
    let rename = format!("/api/v1/data/buckets/{LAKE}/storage/rename");
    let keys = ["_tables/sensors/_namespace.json"];
    let body = json!({ "from": "_tables/", "to": "moved/", "keys": keys });
    let (status, error) = call(seed, &tenant.token, (Method::POST, &rename), Some(body)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    let namespace = format!("{CATALOG}/namespaces/sensors");
    let (status, error) = call(seed, &tenant.token, (Method::DELETE, &namespace), None).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["error"]["type"], "NamespaceNotEmptyException");
    let table = format!("{namespace}/tables/readings?purgeRequested=true");
    let (status, _) = call(seed, &tenant.token, (Method::DELETE, &table), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, error) = call(seed, &tenant.token, (Method::GET, &table), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"]["type"], "NoSuchTableException");
    let (status, _) = call(seed, &tenant.token, (Method::DELETE, &namespace), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(seed, &tenant.token, (Method::HEAD, &namespace), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, listed) = call(
        seed,
        &tenant.token,
        (Method::GET, &format!("{CATALOG}/namespaces")),
        None,
    )
    .await?;
    assert_eq!(listed["namespaces"], json!([]));
    Ok(())
}
