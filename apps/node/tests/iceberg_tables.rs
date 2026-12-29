//! Tests table buckets end to end on one node: the REST routes, the Iceberg REST catalog as a
//! client speaks it, the S3 writes the table layout allows, and the refusals around them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aruna_core::query::{QueryError, QueryGrant, QueryOutput, QueryRunner, QueryTask, WorkClass};
use aruna_core::user::id::UserId;
use aruna_ops_data::transfer::table_sweep::SweepTablesOperation;
use aruna_runner::driver::drive;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shared::{
    S3Credentials, SeedNode, TestResult, create_bearer_token, create_group_http,
    create_s3_credentials, run_step, s3_client, spawn_complete_seed, spawn_rest_server,
};
use ulid::Ulid;

const LAKE: &str = "lake";
const CATALOG: &str = "/iceberg/v1/lake";

struct Tenant {
    token: String,
    group_id: String,
    s3: S3Client,
    credentials: S3Credentials,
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
        credentials,
    })
}

/// Sends `body` to `path` below the node's base URL and returns the status and JSON answer.
pub(crate) async fn call(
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
        run_step("stale_drop_refused", stale_drop_refused(&seed, &tenant)).await?;
        let missing = missing_files_refused(&seed, &tenant, &location);
        run_step("missing_files_refused", missing).await?;
        run_step(
            "releases_pin_snapshots",
            releases_pin_snapshots(&seed, &tenant),
        )
        .await?;
        run_step(
            "collection_keeps_young",
            collection_keeps_young(&seed, &tenant),
        )
        .await?;
        run_step("files_round_trip", files_round_trip(&seed, &tenant)).await?;
        let partitioned = partitioned_import_refused(&seed, &tenant);
        run_step("partitioned_import_refused", partitioned).await?;
        run_step("strangers_are_refused", strangers_are_refused(&seed)).await?;
        run_step(
            "policies_deny_catalog",
            policies_deny_catalog(&seed, &tenant),
        )
        .await?;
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

/// Hands tasks to the node's workers but answers the first append commit as busy.
struct BusyOnce {
    workers: Arc<dyn QueryRunner>,
    refused: AtomicBool,
}

#[async_trait::async_trait]
impl QueryRunner for BusyOnce {
    async fn run(
        &self,
        class: WorkClass,
        grant: QueryGrant,
        task: QueryTask,
    ) -> Result<QueryOutput, QueryError> {
        let commit = matches!(task, QueryTask::FinishCommit { .. });
        if commit && !self.refused.swap(true, Ordering::SeqCst) {
            return Err(QueryError::Busy);
        }
        self.workers.run(class, grant, task).await
    }
}

/// An import that could not append takes its new table back, so the same request works again.
#[tokio::test]
async fn failed_import_undone() -> TestResult<()> {
    let mut seed = spawn_complete_seed().await?;
    let mut context = seed.context.as_ref().clone();
    context.query_handle = Some(Arc::new(BusyOnce {
        workers: context.query_handle.ok_or("the node runs no workers")?,
        refused: AtomicBool::new(false),
    }));
    let (realm_id, node_id) = (seed.realm_id, seed.net.node_id());
    let capabilities = seed.capabilities.clone();
    let server = spawn_rest_server(Arc::new(context), realm_id, node_id, capabilities);
    let (base_url, _, server) = server.await?;
    seed.base_url = base_url;
    let result = async {
        let tenant = tenant(&seed).await?;
        let token = tenant.token.as_str();
        let buckets = format!("/api/v1/data/groups/{}/table-buckets", tenant.group_id);
        let body = json!({ "name": LAKE });
        let (status, error) = call(&seed, token, (Method::POST, &buckets), Some(body)).await?;
        assert_eq!(status, StatusCode::CREATED, "{error}");
        let import = format!("/data/buckets/{LAKE}/tables/lab/plates/import");
        let table = format!("{CATALOG}/namespaces/lab/tables/plates");
        let options = [("options", json!({ "create_namespace": true }))];
        let file = ("plates.csv", b"plate,reading\n1,0.5\n".to_vec());

        let (status, error) = upload(&seed, token, &import, file.clone(), &options).await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}");
        let (status, left) = call(&seed, token, (Method::GET, &table), None).await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{left}");

        let (status, imported) = upload(&seed, token, &import, file, &options).await?;
        assert_eq!(status, StatusCode::CREATED, "{imported}");
        assert_eq!(imported["row_count"], 1);
        Ok(())
    }
    .await;
    server.abort();
    seed.shutdown().await;
    result
}

/// Posts a multipart form with `file` and the text `fields` below `/api/v1`.
async fn upload(
    seed: &SeedNode,
    token: &str,
    path: &str,
    (name, bytes): (&str, Vec<u8>),
    fields: &[(&str, Value)],
) -> TestResult<(StatusCode, Value)> {
    let mut form = reqwest::multipart::Form::new();
    for (field, value) in fields {
        let text = value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_string);
        form = form.text(field.to_string(), text);
    }
    let part = reqwest::multipart::Part::bytes(bytes).file_name(name.to_string());
    let response = reqwest::Client::new()
        .post(format!("{}/api/v1{path}", seed.base_url))
        .bearer_auth(token)
        .multipart(form.part("file", part))
        .send()
        .await?;
    let status = response.status();
    Ok((status, response.json().await.unwrap_or(Value::Null)))
}

/// Downloads an export below `/api/v1`: its status, media type, file name header and bytes.
async fn download(
    seed: &SeedNode,
    token: &str,
    path: &str,
) -> TestResult<(StatusCode, String, String, Vec<u8>)> {
    let response = reqwest::Client::new()
        .get(format!("{}/api/v1{path}", seed.base_url))
        .bearer_auth(token)
        .send()
        .await?;
    let header = |name: reqwest::header::HeaderName| {
        let value = response.headers().get(name).and_then(|v| v.to_str().ok());
        value.unwrap_or_default().to_string()
    };
    let media = header(reqwest::header::CONTENT_TYPE);
    let disposition = header(reqwest::header::CONTENT_DISPOSITION);
    let status = response.status();
    Ok((status, media, disposition, response.bytes().await?.to_vec()))
}

async fn files_round_trip(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let token = tenant.token.as_str();
    let base = format!("/data/buckets/{LAKE}/tables");
    let csv = b"plate,reading,taken\n2,1.5,2026-01-03\n1,0.5,2026-01-02\n".to_vec();
    let preview = format!("{base}/import/preview");
    let (status, previewed) =
        upload(seed, token, &preview, ("plates.csv", csv.clone()), &[]).await?;
    assert_eq!(status, StatusCode::OK, "{previewed}");
    let types: Vec<_> = (previewed["columns"].as_array().ok_or("no columns")?.iter())
        .map(|column| column["iceberg_type"].clone())
        .collect();
    assert_eq!(types, [json!("long"), json!("double"), json!("date")]);
    assert_eq!(previewed["row_count"], 2);
    let plain = "/data/buckets/plain/tables/import/preview";
    let (status, _) = upload(seed, token, plain, ("plates.csv", csv.clone()), &[]).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = upload(seed, token, &preview, ("plates.txt", csv.clone()), &[]).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let import = format!("{base}/imports/plates/import");
    let (status, _) = upload(seed, token, &import, ("plates.csv", csv.clone()), &[]).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "the namespace is missing");
    let create = [(
        "options",
        json!({ "create_namespace": true, "sort_by": ["plate"], "lookup": ["plate"] }),
    )];
    let (status, created) =
        upload(seed, token, &import, ("plates.csv", csv.clone()), &create).await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(
        (
            &created["created_namespace"],
            &created["created_table"],
            &created["row_count"]
        ),
        (&json!(true), &json!(true), &json!(2))
    );
    let first_snapshot = created["snapshot_id"].as_i64().ok_or("no snapshot")?;
    let (status, _) = upload(seed, token, &import, ("plates.csv", csv.clone()), &create).await?;
    assert_eq!(status, StatusCode::CONFLICT, "the table exists");
    let append = [("options", json!({ "mode": "append" }))];
    let tsv = b"plate\treading\n3\t2.5\n".to_vec();
    let (status, appended) = upload(seed, token, &import, ("more.tsv", tsv), &append).await?;
    assert_eq!(status, StatusCode::OK, "{appended}");
    assert_eq!(appended["created_table"], false);
    for (name, bytes) in [
        ("bad.csv", "plate,unknown\n4,x\n"),
        ("bad.csv", "plate\nabc\n"),
    ] {
        let file = (name, bytes.as_bytes().to_vec());
        let (status, error) = upload(seed, token, &import, file, &append).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    }
    let oversized = vec![b'1'; (32 << 20) + 1];
    let (status, _) = upload(seed, token, &import, ("big.csv", oversized), &append).await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let export = format!("{base}/imports/plates/export");
    let (status, media, disposition, body) = download(seed, token, &export).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(media, "text/csv; charset=utf-8");
    assert_eq!(disposition, "attachment; filename=\"imports_plates.csv\"");
    let text = String::from_utf8(body)?;
    assert!(text.starts_with("plate,reading,taken\n"), "{text}");
    assert_eq!(text.lines().count(), 4, "{text}");
    let path = format!("{export}?format=tsv&limit=1");
    let (_, media, _, body) = download(seed, token, &path).await?;
    assert_eq!(media, "text/tab-separated-values; charset=utf-8");
    assert_eq!(String::from_utf8(body)?.lines().count(), 2);
    let path = format!("{export}?snapshot_id={first_snapshot}");
    let (_, _, _, body) = download(seed, token, &path).await?;
    assert_eq!(String::from_utf8(body)?.lines().count(), 3);
    let releases = format!("/api/v1{base}/imports/plates/releases");
    let label = json!({ "label": "v1" });
    let (status, released) = call(seed, token, (Method::POST, &releases), Some(label)).await?;
    assert_eq!(status, StatusCode::OK, "{released}");
    let (_, _, _, body) = download(seed, token, &format!("{export}?release=v1")).await?;
    assert_eq!(String::from_utf8(body)?.lines().count(), 4);
    let missing_inspect = format!("/api/v1{base}/imports/plates/inspect?snapshot_id=1");
    let (status, _) = call(seed, token, (Method::GET, &missing_inspect), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _, _) = download(seed, token, &format!("{export}?snapshot_id=1")).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let job = json!({
        "bucket": LAKE,
        "sql": "SELECT * FROM p",
        "tables": { "p": { "table": "imports.plates", "snapshot_id": 1 } },
        "output_bucket": "plain"
    });
    let (status, _) = call(
        seed,
        token,
        (Method::POST, "/api/v1/data/sql/jobs"),
        Some(job),
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _, _) = download(seed, token, "/data/buckets/plain/tables/a/b/export").await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Exported files import again into new tables, with all their rows.
    for (format, media, file) in [
        (
            "xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "p.xlsx",
        ),
        ("parquet", "application/vnd.apache.parquet", "p.parquet"),
        (
            "arrow_ipc",
            "application/vnd.apache.arrow.stream",
            "p.arrows",
        ),
    ] {
        let path = format!("{export}?format={format}");
        let (status, found, disposition, bytes) = download(seed, token, &path).await?;
        assert_eq!((status, found.as_str()), (StatusCode::OK, media));
        assert!(disposition.contains("imports_plates."), "{disposition}");
        let target = format!("{base}/imports/from_{format}/import");
        let either = [("options", json!({ "mode": "create_or_append" }))];
        let (status, created) = upload(seed, token, &target, (file, bytes), &either).await?;
        assert_eq!(status, StatusCode::CREATED, "{format}: {created}");
        assert_eq!(created["row_count"], 3, "{format}");
    }
    // The imported tables drop like any other, so the namespace drops too.
    let namespace = format!("{CATALOG}/namespaces/imports");
    for table in ["plates", "from_xlsx", "from_parquet", "from_arrow_ipc"] {
        let path = format!("{namespace}/tables/{table}");
        let (status, error) = call(seed, token, (Method::DELETE, &path), None).await?;
        assert_eq!(status, StatusCode::NO_CONTENT, "{table}: {error}");
    }
    let (status, error) = call(seed, token, (Method::DELETE, &namespace), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    Ok(())
}

/// An append to a partitioned table is refused before its converted data file is stored.
async fn partitioned_import_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let token = tenant.token.as_str();
    let namespace = format!("{CATALOG}/namespaces/layouts");
    let body = json!({ "namespace": ["layouts"] });
    let path = format!("{CATALOG}/namespaces");
    let (status, error) = call(seed, token, (Method::POST, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::OK, "{error}");
    let spec = json!({ "spec-id": 0, "fields": [
        { "source-id": 2, "field-id": 1000, "name": "site", "transform": "identity" }
    ]});
    let body = json!({ "name": "by_site", "schema": schema(), "partition-spec": spec });
    let tables = format!("{namespace}/tables");
    let (status, created) = call(seed, token, (Method::POST, &tables), Some(body)).await?;
    assert_eq!(status, StatusCode::OK, "{created}");
    let location = created["metadata"]["location"]
        .as_str()
        .ok_or("no location")?;
    let root = location.strip_prefix("s3://lake/").ok_or("no table root")?;
    let import = format!("/data/buckets/{LAKE}/tables/layouts/by_site/import");
    let file = ("sites.csv", b"id,site\n1,north\n".to_vec());
    let append = [("options", json!({ "mode": "append" }))];
    let (status, error) = upload(seed, token, &import, file, &append).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    let listed = (tenant.s3.list_objects_v2().bucket(LAKE)).prefix(format!("{root}/data/"));
    assert_eq!(listed.send().await?.key_count(), Some(0));
    let table = format!("{tables}/by_site");
    let (status, error) = call(seed, token, (Method::DELETE, &table), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let (status, error) = call(seed, token, (Method::DELETE, &namespace), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    Ok(())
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
    // Clients ask for a branch, a tag or a metadata table of a table this way, and only a
    // missing table lets them go on.
    let nested = format!("{CATALOG}/namespaces/sensors%1Freadings/tables/snapshots");
    for unknown in [nested, format!("{path}/Readings")] {
        let (status, error) = call(seed, &tenant.token, (Method::GET, &unknown), None).await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}: {error}");
        assert_eq!(error["error"]["type"], "NoSuchTableException");
        let (status, _) = call(seed, &tenant.token, (Method::HEAD, &unknown), None).await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    }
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
    // A new table file is written once: a retry of the same bytes answers its version, and
    // other bytes under the key are refused.
    let key = format!("{root}/data/part-0.parquet");
    let first = put(key.clone()).await?;
    let again = put(key.clone()).await?;
    assert_eq!(again.version_id(), first.version_id());
    let body = ByteStream::from(b"PAR2".to_vec());
    let other = tenant
        .s3
        .put_object()
        .bucket(LAKE)
        .key(key)
        .body(body)
        .send()
        .await;
    let code = other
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

/// A drop naming a table that was replaced meanwhile is refused and leaves the replacement.
async fn stale_drop_refused(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let token = tenant.token.as_str();
    let tables = format!("{CATALOG}/namespaces/sensors/tables");
    let table = format!("{tables}/scratch");
    let body = json!({ "name": "scratch", "schema": schema() });
    let (status, first) = call(seed, token, (Method::POST, &tables), Some(body.clone())).await?;
    assert_eq!(status, StatusCode::OK, "{first}");
    let first = first["metadata"]["table-uuid"].as_str().ok_or("no uuid")?;
    let named = |uuid: &str| format!("{table}?expectedTableUuid={uuid}");
    let (status, error) = call(seed, token, (Method::DELETE, &named(first)), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    let (status, second) = call(seed, token, (Method::POST, &tables), Some(body)).await?;
    assert_eq!(status, StatusCode::OK, "{second}");
    let second = second["metadata"]["table-uuid"].as_str().ok_or("no uuid")?;
    assert_ne!(first, second);
    let (status, error) = call(seed, token, (Method::DELETE, &named(first)), None).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert_eq!(error["error"]["type"], "CommitFailedException");
    let (status, loaded) = call(seed, token, (Method::GET, &table), None).await?;
    assert_eq!(status, StatusCode::OK, "{loaded}");
    assert_eq!(loaded["metadata"]["table-uuid"], second);
    let (status, error) = call(seed, token, (Method::DELETE, &table), None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{error}");
    Ok(())
}

/// A commit whose snapshot names a file the table does not store is refused; the pointer stays.
async fn missing_files_refused(seed: &SeedNode, tenant: &Tenant, location: &str) -> TestResult<()> {
    let path = format!("{CATALOG}/namespaces/sensors/tables/readings");
    let (_, before) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let list = format!("{location}/metadata/snap-404-missing.avro");
    let commit = json!({ "updates": [
        { "action": "add-snapshot", "snapshot": { "snapshot-id": 404, "sequence-number": 1,
            "timestamp-ms": now.as_millis() as u64, "manifest-list": list,
            "summary": { "operation": "append" }, "schema-id": 0 } },
        { "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 404 }
    ]});
    let (status, error) = call(seed, &tenant.token, (Method::POST, &path), Some(commit)).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert!(error.to_string().contains("cannot be read"), "{error}");
    let (_, after) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(after["metadata-location"], before["metadata-location"]);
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
        (Method::GET, format!("/iceberg/v1/config?warehouse={LAKE}")),
    ] {
        let body = (method == Method::POST).then(|| json!({ "updates": [] }));
        let (status, _) = call(seed, &token, (method, &path), body).await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
    Ok(())
}

async fn collection_keeps_young(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // Every file is younger than the grace, so a collection keeps all of them, the live pointer
    // and metadata included; a stranger may not collect.
    let path = format!("/api/v1/data/buckets/{LAKE}/tables/sensors/readings/collect");
    let body = json!({ "grace_hours": 1, "expire_after_hours": 0 });
    let (status, report) = call(seed, &tenant.token, (Method::POST, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["purged"], 0);
    assert!(
        report["retained"].as_u64().is_some_and(|kept| kept >= 3),
        "{report}"
    );
    let table = format!("{CATALOG}/namespaces/sensors/tables/readings");
    let (status, _) = call(seed, &tenant.token, (Method::GET, &table), None).await?;
    assert_eq!(status, StatusCode::OK);
    Ok(())
}

async fn set_policies(seed: &SeedNode, tenant: &Tenant, policies: Value) -> TestResult<()> {
    let path = format!("/api/v1/access/policies/group/{}", tenant.group_id);
    let body = json!({ "policies": policies });
    let (status, _) = call(seed, &tenant.token, (Method::PUT, &path), Some(body)).await?;
    assert_eq!(status, StatusCode::OK);
    Ok(())
}

async fn policies_deny_catalog(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    // A group deny policy reaches the catalog like any REST route, for reads and commits.
    let deny = json!([{ "name": "no-readings", "kind": "deny", "enabled": true,
        "expression": "operation == 'rest' && path.endsWith('_tables/sensors/readings')" }]);
    set_policies(seed, tenant, deny).await?;
    let path = format!("{CATALOG}/namespaces/sensors/tables/readings");
    let (status, error) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    assert_eq!(error["error"]["type"], "ForbiddenException");
    let commit = json!({ "updates": [] });
    let (status, _) = call(seed, &tenant.token, (Method::POST, &path), Some(commit)).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let namespaces = format!("{CATALOG}/namespaces");
    let (status, _) = call(seed, &tenant.token, (Method::GET, &namespaces), None).await?;
    assert_eq!(status, StatusCode::OK);
    set_policies(seed, tenant, json!([])).await?;
    let (status, _) = call(seed, &tenant.token, (Method::GET, &path), None).await?;
    assert_eq!(status, StatusCode::OK);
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
    // The node's sweep still visits the dropped table from its ledger, the namespace gone;
    // everything is younger than the grace, so the files stay for now.
    let (mut cursor, mut swept) = (None, 0);
    loop {
        let ids = (seed.realm_id, seed.net.node_id());
        let page = SweepTablesOperation::new(ids, cursor);
        let outcome = drive(page, seed.context.as_ref()).await?;
        swept += outcome.collected;
        if !outcome.more {
            break;
        }
        cursor = outcome.next;
    }
    assert!(swept >= 1, "{swept}");
    Ok(())
}

async fn releases_pin_snapshots(seed: &SeedNode, tenant: &Tenant) -> TestResult<()> {
    let base = format!("/api/v1/data/buckets/{LAKE}/tables/sensors/readings");
    let table = json!({ "table": "sensors.readings" });
    let sql = json!({ "sql": "SELECT count(*) AS n FROM r", "tables": { "r": table } });
    let path = format!("/api/v1/data/buckets/{LAKE}/sql");
    let (status, answer) = call(seed, &tenant.token, (Method::POST, &path), Some(sql)).await?;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["rows"][0]["n"], 0);
    let (status, inspected) = call(
        seed,
        &tenant.token,
        (Method::GET, &format!("{base}/inspect")),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{inspected}");
    assert_eq!(inspected["columns"][1]["name"], "site");

    let release = json!({ "label": "v1" });
    let releases = format!("{base}/releases");
    let (status, released) = call(
        seed,
        &tenant.token,
        (Method::POST, &releases),
        Some(release),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{released}");
    assert_eq!(
        released["key"],
        "_releases/sensors/readings/v1.rocrate.json"
    );
    // Only what the snapshot reaches is pinned: the pointer and its metadata file, not the
    // replaced metadata files or the orphan table file written earlier.
    assert_eq!(released["files"], 2, "{released}");
    let bad = json!({ "label": "../v2" });
    let (status, _) = call(seed, &tenant.token, (Method::POST, &releases), Some(bad)).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // A later commit moves the pointer; the release still reads the metadata it pinned.
    let commit =
        json!({ "updates": [{ "action": "set-properties", "updates": { "quality": "checked" } }] });
    let table_path = format!("{CATALOG}/namespaces/sensors/tables/readings");
    let (status, _) = call(
        seed,
        &tenant.token,
        (Method::POST, &table_path),
        Some(commit),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let again = Some(json!({ "label": "v1" }));
    let (status, error) = call(seed, &tenant.token, (Method::POST, &releases), again).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    let pinned = format!("{base}/inspect?release=v1");
    let (status, inspected) = call(seed, &tenant.token, (Method::GET, &pinned), None).await?;
    assert_eq!(status, StatusCode::OK, "{inspected}");
    assert_eq!(
        inspected["metadata_location"],
        released["metadata_location"]
    );
    let (_, current) = call(
        seed,
        &tenant.token,
        (Method::GET, &format!("{base}/inspect")),
        None,
    )
    .await?;
    assert_ne!(current["metadata_location"], released["metadata_location"]);
    // A release pins its own snapshot, so a second snapshot selector is refused.
    let both = format!("{base}/inspect?release=v1&snapshot_id=1");
    let (status, error) = call(seed, &tenant.token, (Method::GET, &both), None).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        error.to_string().contains("pins its own snapshot"),
        "{error}"
    );
    let missing = format!("{base}/inspect?release=v9");
    let (status, _) = call(seed, &tenant.token, (Method::GET, &missing), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Only the release route writes release crates; S3 may delete one only by its version.
    let crate_key = "_releases/sensors/readings/v1.rocrate.json";
    let body = ByteStream::from(b"{}".to_vec());
    let put = tenant
        .s3
        .put_object()
        .bucket(LAKE)
        .key(crate_key)
        .body(body)
        .send()
        .await;
    let code = put.err().and_then(|error| error.code().map(str::to_string));
    assert_eq!(code.as_deref(), Some("AccessDenied"));
    let ordinary = json!({ "key": "_releases/sensors/readings/v3.rocrate.json", "label": "v3",
        "prefix": "_tables/sensors/readings/" });
    let path = format!("/api/v1/data/buckets/{LAKE}/releases");
    let (status, answer) = call(seed, &tenant.token, (Method::POST, &path), Some(ordinary)).await?;
    assert_ne!(status, StatusCode::OK, "{answer}");
    let version = released["version_id"]
        .as_str()
        .ok_or("no release version")?;
    let delete = tenant
        .s3
        .delete_object()
        .bucket(LAKE)
        .key(crate_key)
        .version_id(version);
    delete.send().await?;
    let (status, _) = call(seed, &tenant.token, (Method::GET, &pinned), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

/// A PyIceberg client creating, appending to and scanning a table, its writes going to the
/// node's S3 surface with the tenant's own credentials.
const PYICEBERG: &str = r#"
import os
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

env = os.environ
catalog = RestCatalog("aruna", **{
    "uri": env["ICEBERG_URI"], "warehouse": env["WAREHOUSE"], "token": env["TOKEN"],
    "s3.endpoint": env["S3_ENDPOINT"], "s3.access-key-id": env["S3_KEY"],
    "s3.secret-access-key": env["S3_SECRET"], "s3.region": "us-east-1",
})
catalog.create_namespace("lab")
schema = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "site", StringType(), required=False),
)
table = catalog.create_table("lab.samples", schema=schema)
arrow = table.schema().as_arrow()
table.append(pa.Table.from_pylist([{"id": 1, "site": "a"}, {"id": 2, "site": "b"}], schema=arrow))
table.append(pa.Table.from_pylist([{"id": 3, "site": "c"}], schema=arrow))
table = catalog.load_table("lab.samples")
assert table.scan().to_arrow().num_rows == 3
assert ("lab", "samples") in catalog.list_tables("lab")
# Snapshots are listed in no fixed order; the first append is the one without a parent.
print(next(s.snapshot_id for s in table.metadata.snapshots if s.parent_snapshot_id is None))
"#;

/// Runs a real PyIceberg client against the node; needs `uv` and the PyPI packages.
#[tokio::test]
#[ignore = "fetches pyiceberg and pyarrow with uv"]
async fn pyiceberg_interop() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        let tenant = tenant(&seed).await?;
        let path = format!("/api/v1/data/groups/{}/table-buckets", tenant.group_id);
        let body = json!({ "name": "pylake" });
        let (status, _) = call(&seed, &tenant.token, (Method::POST, &path), Some(body)).await?;
        assert_eq!(status, StatusCode::CREATED);
        let endpoint = (seed.s3.as_ref()).ok_or("the seed node runs no S3 server")?;
        let output = tokio::process::Command::new("uv")
            .args([
                "run",
                "--no-project",
                "--with",
                "pyiceberg[pyarrow]==0.12.0",
            ])
            .args(["python", "-I", "-c", PYICEBERG])
            .env("ICEBERG_URI", format!("{}/iceberg", seed.base_url))
            .env("WAREHOUSE", "pylake")
            .env("TOKEN", &tenant.token)
            .env("S3_ENDPOINT", &endpoint.endpoint_url)
            .env("S3_KEY", &tenant.credentials.access_key_id)
            .env("S3_SECRET", &tenant.credentials.access_secret)
            .output()
            .await?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{}",
            stderr.lines().rev().take(25).collect::<Vec<_>>().join("\n")
        );
        let first: i64 = String::from_utf8(output.stdout)?.trim().parse()?;

        let sql = |snapshot: Option<i64>| {
            let table = json!({ "table": "lab.samples", "snapshot_id": snapshot });
            json!({ "sql": "SELECT count(*) AS n, sum(id) AS s FROM t", "tables": { "t": table } })
        };
        let path = "/api/v1/data/buckets/pylake/sql";
        let (status, answer) =
            call(&seed, &tenant.token, (Method::POST, path), Some(sql(None))).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["rows"][0], json!({ "n": 3, "s": 6 }));
        let (_, answer) = call(
            &seed,
            &tenant.token,
            (Method::POST, path),
            Some(sql(Some(first))),
        )
        .await?;
        assert_eq!(answer["rows"][0], json!({ "n": 2, "s": 3 }), "{answer}");
        let releases = "/api/v1/data/buckets/pylake/tables/lab/samples/releases";
        let (status, released) = call(
            &seed,
            &tenant.token,
            (Method::POST, releases),
            Some(json!({ "label": "v1" })),
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{released}");
        // Expiring the first snapshot keeps the current one and the release readable.
        let collect = "/api/v1/data/buckets/pylake/tables/lab/samples/collect";
        let body = json!({ "grace_hours": 1, "expire_after_hours": 0 });
        let (status, report) =
            call(&seed, &tenant.token, (Method::POST, collect), Some(body)).await?;
        assert_eq!(status, StatusCode::OK, "{report}");
        assert_eq!(report["expired_snapshots"], 1, "{report}");
        let (status, answer) =
            call(&seed, &tenant.token, (Method::POST, path), Some(sql(None))).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["rows"][0], json!({ "n": 3, "s": 6 }));
        let (status, _) = call(
            &seed,
            &tenant.token,
            (Method::POST, path),
            Some(sql(Some(first))),
        )
        .await?;
        assert_ne!(status, StatusCode::OK);
        let pinned = "/api/v1/data/buckets/pylake/tables/lab/samples/inspect?release=v1";
        let (status, inspected) = call(&seed, &tenant.token, (Method::GET, pinned), None).await?;
        assert_eq!(status, StatusCode::OK, "{inspected}");
        assert_eq!(inspected["row_count"], 3);
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// The node binary runs a query job from its spec, as a compute job's container does.
#[test]
fn query_job_runs() -> TestResult<()> {
    let binary = env!("CARGO_BIN_EXE_aruna");
    let version = std::process::Command::new(binary)
        .args(["query-job", "--version"])
        .output()?;
    let version: Value = serde_json::from_slice(&version.stdout)?;
    assert_eq!(version["protocol"], aruna_query::job::JOB_PROTOCOL);
    let folder = tempfile::tempdir()?;
    let (inputs, output) = (folder.path().join("query"), folder.path().join("out"));
    std::fs::create_dir_all(&inputs)?;
    std::fs::create_dir_all(&output)?;
    let spec = json!({ "protocol": aruna_query::job::JOB_PROTOCOL, "inputs": [],
        "task": { "Sql": { "sql": "SELECT 1 AS id", "tables": [] } } });
    let spec_path = folder.path().join("spec.json");
    std::fs::write(&spec_path, serde_json::to_vec(&spec)?)?;
    let ran = std::process::Command::new(binary)
        .arg("query-job")
        .arg(&spec_path)
        .env("ARUNA_QUERY_INPUTS", &inputs)
        .env("ARUNA_QUERY_OUTPUT", &output)
        .output()?;
    assert!(
        ran.status.success(),
        "{}",
        String::from_utf8_lossy(&ran.stderr)
    );
    let written: Value = serde_json::from_slice(&ran.stdout)?;
    assert_eq!(written[0]["records"], 1);
    assert!(output.join("result-0.parquet").exists());
    Ok(())
}
