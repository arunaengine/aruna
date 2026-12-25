//! Runs aruna-cli in process against a node: login, buckets, copies, sync, and RO-Crate metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared::{
    self, SeedNode, TestResult, add_user, create_bearer_token, create_group_http,
    create_s3_credentials, s3_client, spawn_complete_seed,
};
use aws_sdk_s3::primitives::ByteStream;
use serde_json::Value;
use std::path::Path;
use std::sync::Once;

static MOCK_KEYRING: Once = Once::new();

/// Runs one command line with a private config folder and returns its standard output.
async fn cli(config: &Path, args: &[&str]) -> TestResult<String> {
    // An in-memory keyring keyed by API URL, so tests stay apart without an OS keyring.
    MOCK_KEYRING.call_once(|| {
        if let Ok(store) = keyring_core::mock::Store::new() {
            keyring_core::set_default_store(store);
        }
    });
    let config = config.to_string_lossy().to_string();
    let mut line = vec!["aruna-cli", "--config-dir", &config];
    line.extend_from_slice(args);
    let mut out = Vec::new();
    // Names the command but not its arguments, which can hold the token.
    let command = args.iter().find(|arg| !arg.starts_with('-')).copied();
    aruna_cli::run_args(line, &mut out).await.map_err(|error| {
        std::io::Error::other(format!("{} failed: {error}", command.unwrap_or("")))
    })?;
    Ok(String::from_utf8(out)?)
}

async fn cli_json(config: &Path, args: &[&str]) -> TestResult<Value> {
    let mut line = vec!["--json"];
    line.extend_from_slice(args);
    Ok(serde_json::from_str(&cli(config, &line).await?)?)
}

/// A node, a group, its admin token and a signed-in CLI profile in `config`.
async fn signed_in(config: &Path, group: &str) -> TestResult<(SeedNode, String, String)> {
    let seed = spawn_complete_seed().await?;
    let token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    add_user(seed.context.as_ref(), seed.user_id).await?;
    let group = create_group_http(&seed.base_url, &token, group).await?;
    let login = cli_json(
        config,
        &["--api", &seed.base_url, "login", "--token", &token],
    )
    .await?;
    assert!(
        login["session_id"].is_string(),
        "login made no CLI session: {login}"
    );
    Ok((seed, group.group_id, token))
}

/// The harness S3 server, which the node does not publish.
fn s3_endpoint(seed: &SeedNode) -> TestResult<String> {
    let endpoint = seed.s3.as_ref().ok_or("the node runs no S3 server")?;
    Ok(endpoint.endpoint_url.clone())
}

/// Bytes that differ per position, so a misplaced part changes the digest.
fn pattern(size: usize, seed: u8) -> Vec<u8> {
    (0..size)
        .map(|index| (index as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[tokio::test]
async fn data_round_trip() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    let (seed, group, token) = signed_in(&config, "cli-data").await?;
    let s3 = s3_endpoint(&seed)?;
    let result = async {
        let whoami = cli_json(&config, &["whoami"]).await?;
        assert!(whoami["user"]["user_id"].is_string(), "{whoami}");
        cli(
            &config,
            &[
                "--s3-endpoint",
                &s3,
                "buckets",
                "create",
                "cli-data",
                "--group",
                &group,
            ],
        )
        .await?;
        let buckets = cli_json(&config, &["buckets", "ls"]).await?;
        assert!(
            buckets
                .as_array()
                .into_iter()
                .flatten()
                .any(|hit| hit["bucket"] == "cli-data"),
            "bucket missing from listing: {buckets}"
        );

        // 11 MiB with 5 MiB parts takes the multipart path with three parts.
        let big = pattern(11 * 1024 * 1024, 7);
        let credentials = create_s3_credentials(&seed.base_url, &token, &group).await?;
        let endpoint = seed.s3.as_ref().ok_or("the node runs no S3 server")?;
        let client = s3_client(endpoint, &credentials);
        // Another client's unfinished upload of the same key is never continued.
        let foreign = client
            .create_multipart_upload()
            .bucket("cli-data")
            .key("up/big.bin")
            .send()
            .await?;
        let foreign_id = foreign.upload_id().unwrap_or_default().to_string();
        // An earlier cp stored part 1 only and kept its upload; cp must continue that upload.
        let started = client
            .create_multipart_upload()
            .bucket("cli-data")
            .key("up/big.bin")
            .send()
            .await?;
        client
            .upload_part()
            .bucket("cli-data")
            .key("up/big.bin")
            .upload_id(started.upload_id().unwrap_or_default())
            .part_number(1)
            .body(ByteStream::from(big[..5 * 1024 * 1024].to_vec()))
            .send()
            .await?;
        let local = dir.path().join("big.bin");
        std::fs::write(&local, &big)?;
        let target = (s3.as_str(), "cli-data", "up/big.bin");
        let upload_id = started.upload_id().unwrap_or_default();
        aruna_cli::keep_upload(&config, target, (&local, 5 * 1024 * 1024), upload_id).await?;
        let local_text = local.to_string_lossy().to_string();
        let up = cli_json(
            &config,
            &[
                "--s3-endpoint",
                &s3,
                "cp",
                &local_text,
                "cli-data/up/",
                "--part-size",
                "5",
            ],
        )
        .await?;
        assert_eq!(up["key"], "up/big.bin");
        assert_eq!(up["verified"], true, "upload not checked by BLAKE3: {up}");
        assert_eq!(up["resumed"], 1, "the stored part was not reused: {up}");
        let open = client
            .list_multipart_uploads()
            .bucket("cli-data")
            .prefix("up/big.bin")
            .send()
            .await?;
        let open: Vec<&str> = (open.uploads().iter())
            .filter_map(|upload| upload.upload_id())
            .collect();
        assert_eq!(
            open,
            [foreign_id.as_str()],
            "only the other upload stays open"
        );

        let listing = cli_json(&config, &["ls", "cli-data/up"]).await?;
        let keys: Vec<&str> = listing["objects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["key"].as_str())
            .collect();
        assert_eq!(keys, vec!["up/big.bin"]);

        let back = dir.path().join("back.bin");
        let back_text = back.to_string_lossy().to_string();
        let down = cli_json(
            &config,
            &[
                "--s3-endpoint",
                &s3,
                "cp",
                "cli-data/up/big.bin",
                &back_text,
            ],
        )
        .await?;
        assert_eq!(down["verified"], true, "{down}");
        assert_eq!(std::fs::read(&back)?, big);

        let tree = dir.path().join("tree");
        std::fs::create_dir_all(tree.join("nested"))?;
        std::fs::write(tree.join("a.txt"), b"first")?;
        std::fs::write(tree.join("nested/b.txt"), b"second")?;
        let tree_text = tree.to_string_lossy().to_string();
        let sync_up = ["--s3-endpoint", &s3, "sync", &tree_text, "cli-data/tree"];
        let planned = cli_json(&config, &[&sync_up[..], &["--dry-run"]].concat()).await?;
        assert_eq!(
            planned["plan"]["transfers"].as_array().map(Vec::len),
            Some(2)
        );
        cli_json(&config, &sync_up).await?;
        let again = cli_json(&config, &[&sync_up[..], &["--dry-run"]].concat()).await?;
        assert_eq!(
            again["plan"]["transfers"].as_array().map(Vec::len),
            Some(0),
            "{again}"
        );
        assert_eq!(again["plan"]["same"], 2, "{again}");

        // Same size, new content: only BLAKE3 can tell.
        std::fs::write(tree.join("a.txt"), b"FIRST")?;
        let changed = cli_json(&config, &[&sync_up[..], &["--dry-run"]].concat()).await?;
        assert_eq!(changed["plan"]["transfers"][0]["path"], "a.txt");
        assert_eq!(changed["plan"]["transfers"][0]["reason"], "checksum");
        cli_json(&config, &sync_up).await?;

        let copy = dir.path().join("copy");
        let copy_text = copy.to_string_lossy().to_string();
        cli_json(
            &config,
            &["--s3-endpoint", &s3, "sync", "cli-data/tree", &copy_text],
        )
        .await?;
        assert_eq!(std::fs::read(copy.join("a.txt"))?, b"FIRST");
        assert_eq!(std::fs::read(copy.join("nested/b.txt"))?, b"second");

        std::fs::write(tree.join("a.csv"), "id\n1\n2\n")?;
        cli_json(&config, &sync_up).await?;
        let down = dir.path().join("down.csv").to_string_lossy().to_string();
        let count = "SELECT count(*) AS n FROM t";
        let query = ["query", "cli-data", count, "--table", "t=tree/a.csv"];
        let output = ["--output", "cli-data/n.csv", "--output-format", "csv"];
        let endpoint = ["--s3-endpoint", &s3];
        let args = [&endpoint[..], &query, &output, &["--download", &down]].concat();
        let answer = cli_json(&config, &args).await?;
        assert_eq!(answer["key"], "n.csv", "{answer}");
        assert_eq!(answer["download"]["local"], down.as_str(), "{answer}");
        assert!(std::fs::read_to_string(&down)?.contains('2'));

        let out = cli_json(&config, &["logout"]).await?;
        assert_eq!(
            out,
            serde_json::json!({ "signed_out": true, "revoked": true })
        );
        let out = cli_json(&config, &["logout"]).await?;
        assert_eq!(out["signed_out"], false);
        assert!(
            cli(&config, &["whoami"]).await.is_err(),
            "whoami works after logout"
        );
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// The printed share link of `bucket` without its secret part.
async fn share_page(config: &Path, bucket: &str) -> TestResult<String> {
    let link = cli(config, &["share", bucket]).await?;
    Ok(link.split('#').next().unwrap_or_default().to_string())
}

#[tokio::test]
async fn share_names_portal() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    let (seed, group, token) = signed_in(&config, "cli-share").await?;
    let s3 = s3_endpoint(&seed)?;
    let result = async {
        let create = ["buckets", "create", "cli-share", "--group", &group];
        cli(
            &config,
            &[&["--s3-endpoint", s3.as_str()][..], &create].concat(),
        )
        .await?;
        // A realm without federation settings names no portal.
        let page = share_page(&config, "cli-share").await?;
        assert!(page.starts_with(&format!("{}/s/", seed.base_url)), "{page}");

        reqwest::Client::new()
            .put(format!("{}/api/v1/system/realm/federation", seed.base_url))
            .bearer_auth(&token)
            .header("If-None-Match", "*")
            .json(&serde_json::json!({
                "name": "Example realm",
                "api_url": "https://api.example.org/api/v1",
                "portal_url": "https://portal.example.org/"
            }))
            .send()
            .await?
            .error_for_status()?;
        let page = share_page(&config, "cli-share").await?;
        assert!(page.starts_with("https://portal.example.org/s/"), "{page}");

        let own = ["--website", "https://www.example.org/"];
        let login = ["--api", &seed.base_url, "login", "--token", &token];
        cli(&config, &[&login[..], &own].concat()).await?;
        let page = share_page(&config, "cli-share").await?;
        assert!(page.starts_with("https://www.example.org/s/"), "{page}");
        // A website given at login counts also when it is the address of the API.
        let own = ["--website", &seed.base_url];
        cli(&config, &[&login[..], &own].concat()).await?;
        let page = share_page(&config, "cli-share").await?;
        assert!(page.starts_with(&format!("{}/s/", seed.base_url)), "{page}");
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// An API where every task has ended, in the state its id names, and plugins can be removed.
async fn ended_tasks() -> TestResult<String> {
    use axum::{Json, Router, extract::Path, http::StatusCode, routing};
    let task =
        |Path(id): Path<String>| async move { Json(serde_json::json!({ "id": id, "state": id })) };
    let cancel = async || Json(serde_json::json!({}));
    let remove = async || StatusCode::NO_CONTENT;
    let app = Router::new()
        .route(
            "/api/v1/ga4gh/tes/v1/tasks/{id}",
            routing::get(task).post(cancel),
        )
        .route("/api/v1/plugin-installs/{id}", routing::delete(remove));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(base)
}

#[tokio::test]
async fn watch_fails_unfinished() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    let (seed, _, _) = signed_in(&config, "cli-watch").await?;
    let result = async {
        let api = ended_tasks().await?;
        let watch = |state| ["--api", &api, "jobs", "watch", state];
        cli(&config, &watch("COMPLETE")).await?;
        cli_json(&config, &watch("COMPLETE")).await?;
        for state in ["EXECUTOR_ERROR", "SYSTEM_ERROR", "CANCELED", "PREEMPTED"] {
            for watched in [
                cli(&config, &watch(state)).await.err(),
                cli_json(&config, &watch(state)).await.err(),
            ] {
                let error = watched.ok_or(format!("watch succeeded for {state}"))?;
                assert!(error.to_string().contains(state), "{error}");
            }
        }
        // Each command answers a script with one JSON document.
        let cancelled = cli_json(&config, &["--api", &api, "jobs", "cancel", "T1"]).await?;
        assert_eq!(cancelled["id"], "T1");
        let removed = cli_json(&config, &["--api", &api, "plugin", "remove", "P1"]).await?;
        assert_eq!(removed["id"], "P1");
        let folder = dir.path().join("demo").to_string_lossy().to_string();
        let created = cli_json(&config, &["plugin", "new", "demo", "--path", &folder]).await?;
        assert_eq!(created["path"], folder.as_str());
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

#[tokio::test]
async fn revokes_unusable_session() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    let (seed, group, token) = signed_in(&config, "cli-revoke").await?;
    let result = async {
        // Without --s3-endpoint the session has no endpoint, so the CLI must revoke it.
        let error = cli(&config, &["s3", "env", "--group", &group])
            .await
            .err()
            .ok_or("s3 env worked without an S3 endpoint")?;
        assert!(error.to_string().contains("s3 failed"), "{error}");
        let listed: Value = reqwest::Client::new()
            .get(format!("{}/api/v1/access/s3/sessions", seed.base_url))
            .bearer_auth(&token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(listed["sessions"], serde_json::json!([]), "{listed}");
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

#[tokio::test]
async fn metadata_round_trip() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    let (seed, group, _) = signed_in(&config, "cli-meta").await?;
    let result = async {
        let rocrate = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                 "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": "./"}},
                {"@id": "./", "@type": "Dataset", "name": "Quokka field notes",
                 "description": "Counts of quokkas from the zyxwquokka survey",
                 "datePublished": "2026-11-01",
                 "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}
            ]
        });
        let folder = dir.path().join("crate");
        std::fs::create_dir_all(&folder)?;
        std::fs::write(folder.join("ro-crate-metadata.json"), rocrate.to_string())?;
        let folder_text = folder.to_string_lossy().to_string();

        let verdict = cli_json(
            &config,
            &["meta", "validate", &folder_text, "--group", &group],
        )
        .await?;
        assert_eq!(verdict["accepted"], true, "{verdict}");
        let created = cli_json(
            &config,
            &["meta", "create", &folder_text, "--group", &group],
        )
        .await?;
        let id = created["document_id"]
            .as_str()
            .ok_or_else(|| std::io::Error::other(format!("no document id: {created}")))?
            .to_string();
        assert_eq!(created["document_path"], "datasets/quokka-field-notes");

        shared::wait_until("the new crate in search", shared::WAIT_CAP, || async {
            cli_json(&config, &["meta", "search", "zyxwquokka"])
                .await
                .is_ok_and(|page| {
                    page["hits"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|hit| hit["document_id"] == id.as_str())
                })
        })
        .await?;

        let output = dir.path().join("export.json");
        let output_text = output.to_string_lossy().to_string();
        // A search hit can come before the graph is marked materialized, which export needs.
        shared::wait_until("the crate export", shared::WAIT_CAP, || async {
            cli(&config, &["meta", "export", &id, "-o", &output_text])
                .await
                .is_ok()
        })
        .await?;
        let exported: Value = serde_json::from_slice(&std::fs::read(&output)?)?;
        let names: Vec<&str> = exported["@graph"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entity| entity["name"].as_str())
            .collect();
        assert!(names.contains(&"Quokka field notes"), "{exported}");

        let listed = cli_json(&config, &["meta", "ls", "--group", &group]).await?;
        assert!(
            listed["documents"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|document| document["document_id"] == id.as_str()),
            "{listed}"
        );
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}
