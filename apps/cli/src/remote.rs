//! Parses `bucket/key` paths, finds the node that serves a bucket, and lists its objects.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::client::Api;
use crate::error::CliError;
use serde::{Deserialize, Serialize};

/// The prefix of an object's content address; the rest is its BLAKE3 digest in hex.
const CONTENT_PREFIX: &str = "https://w3id.org/aruna/data/";

/// A bucket and a key or prefix inside it, written `bucket/key` or `s3://bucket/key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemotePath {
    pub bucket: String,
    pub key: String,
}

impl RemotePath {
    pub fn parse(raw: &str) -> Result<Self, CliError> {
        let trimmed = raw.strip_prefix("s3://").unwrap_or(raw);
        let (bucket, key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
        if bucket.is_empty() || bucket.contains(['\\', ' ']) {
            return Err(CliError::usage(format!(
                "{raw} is not a remote path; write bucket/key"
            )));
        }
        Ok(Self {
            bucket: bucket.to_string(),
            key: key.to_string(),
        })
    }

    /// The key as a listing prefix: empty, or ending with `/`.
    pub fn folder(&self) -> String {
        match self.key.trim_end_matches('/') {
            "" => String::new(),
            key => format!("{key}/"),
        }
    }
}

/// Whether the argument names remote data without doubt.
pub fn is_explicit(raw: &str) -> bool {
    raw.starts_with("s3://")
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BucketHit {
    pub bucket: String,
    pub node_id: String,
    pub group_id: String,
    pub group_name: Option<String>,
    #[serde(default)]
    pub created_at: String,
    pub set_id: Option<String>,
    #[serde(default)]
    pub public: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct BucketPage {
    #[serde(default)]
    pub hits: Vec<BucketHit>,
    #[serde(default)]
    pub nodes_queried: usize,
    #[serde(default)]
    pub nodes_failed: usize,
    #[serde(default)]
    pub failed_nodes: Vec<String>,
    pub next_cursor: Option<String>,
}

/// The distributed bucket that a node's bucket is a member of.
#[derive(Debug, Deserialize)]
struct BucketSet {
    set_id: String,
    group_id: String,
}

/// The node and group that serve one bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub bucket: String,
    pub node_id: String,
    pub group_id: String,
    pub set_id: Option<String>,
}

/// Picks the node for a bucket like the portal does: the named node, else the signed-in node,
/// else the only host, else any member of one distributed bucket. Several hosts need `--node`.
pub fn choose_node(
    bucket: &str,
    page: &BucketPage,
    local: Option<&str>,
    wanted: Option<&str>,
) -> Result<Placement, CliError> {
    let hits: Vec<&BucketHit> = page
        .hits
        .iter()
        .filter(|hit| hit.bucket == bucket)
        .collect();
    let pick = |hit: &BucketHit| Placement {
        bucket: hit.bucket.clone(),
        node_id: hit.node_id.clone(),
        group_id: hit.group_id.clone(),
        set_id: hit.set_id.clone(),
    };
    if hits.is_empty() {
        let partial = match page.nodes_failed {
            0 => String::new(),
            failed => format!(
                "; {failed} of {} nodes did not answer, so it may be on one of them",
                page.nodes_queried
            ),
        };
        return Err(CliError::routing(format!(
            "bucket {bucket} was not found or is not readable{partial}"
        )));
    }
    if let Some(wanted) = wanted {
        return match hits.iter().find(|hit| hit.node_id == wanted) {
            Some(hit) => Ok(pick(hit)),
            None => Err(CliError::routing(format!(
                "bucket {bucket} is not on node {wanted}; it is on {}",
                node_list(&hits)
            ))),
        };
    }
    if let Some(hit) = hits.iter().find(|hit| Some(hit.node_id.as_str()) == local) {
        return Ok(pick(hit));
    }
    let first = hits[0];
    let one_set = first.set_id.is_some() && hits.iter().all(|hit| hit.set_id == first.set_id);
    if hits.len() == 1 || one_set {
        return Ok(pick(first));
    }
    Err(CliError::routing(format!(
        "bucket {bucket} exists on several nodes ({}); choose one with --node",
        node_list(&hits)
    )))
}

fn node_list(hits: &[&BucketHit]) -> String {
    let nodes: Vec<&str> = hits.iter().map(|hit| hit.node_id.as_str()).collect();
    nodes.join(", ")
}

/// Searches the realm for a bucket and returns where it is served and that node's API.
pub async fn locate(
    api: &Api,
    bucket: &str,
    wanted: Option<&str>,
) -> Result<(Placement, Api), CliError> {
    let mut found = BucketPage::default();
    let mut cursor: Option<String> = None;
    loop {
        let mut query = vec![("q", bucket.to_string()), ("limit", "50".to_string())];
        query.extend(cursor.clone().map(|cursor| ("cursor", cursor)));
        let page: BucketPage = api.get("search/buckets", &query).await?;
        merge_page(&mut found, page, bucket);
        // A node that keeps failing holds the cursor in place, which ends the search here.
        match found.next_cursor.take() {
            Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
            _ => break,
        }
    }
    // The search shows one member of a distributed bucket, so a named one tells itself.
    let hidden = wanted.filter(|node| found.hits.iter().all(|hit| hit.node_id != *node));
    if let Some(node) = hidden
        && found.hits.iter().any(|hit| hit.set_id.is_some())
    {
        let node_api = api.for_node(node).await?;
        let path = format!("data/buckets/{bucket}/distribution");
        match node_api.get::<BucketSet>(&path, &[]).await {
            Ok(set) => {
                let placement = Placement {
                    bucket: bucket.to_string(),
                    node_id: node.to_string(),
                    group_id: set.group_id,
                    set_id: Some(set.set_id),
                };
                return Ok((placement, node_api));
            }
            Err(CliError::Api(error)) if error.status == 404 => {}
            Err(error) => return Err(error),
        }
    }
    let placement = choose_node(bucket, &found, api.node_id.as_deref(), wanted)?;
    let node_api = api.for_node(&placement.node_id).await?;
    Ok((placement, node_api))
}

/// Adds a page's exact-name hits to `found` and keeps its cursor and worst failure count.
fn merge_page(found: &mut BucketPage, page: BucketPage, bucket: &str) {
    found
        .hits
        .extend(page.hits.into_iter().filter(|hit| hit.bucket == bucket));
    found.nodes_queried = found.nodes_queried.max(page.nodes_queried);
    found.nodes_failed = found.nodes_failed.max(page.nodes_failed);
    found.next_cursor = page.next_cursor;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ObjectEntry {
    pub key: String,
    pub size: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub content_id: Option<String>,
}

impl ObjectEntry {
    /// The BLAKE3 digest of the content, when the node has read the bytes.
    pub fn blake3(&self) -> Option<&str> {
        self.content_id.as_deref()?.strip_prefix(CONTENT_PREFIX)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ObjectPage {
    #[serde(default)]
    pub objects: Vec<ObjectEntry>,
    #[serde(default)]
    pub prefixes: Vec<String>,
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub stale_ranges: Vec<String>,
}

pub async fn list_page(
    api: &Api,
    bucket: &str,
    prefix: &str,
    delimiter: bool,
    cursor: Option<String>,
) -> Result<ObjectPage, CliError> {
    let mut query = vec![("limit", "1000".to_string())];
    if !prefix.is_empty() {
        query.push(("prefix", prefix.to_string()));
    }
    if delimiter {
        query.push(("delimiter", "/".to_string()));
    }
    if let Some(cursor) = cursor {
        query.push(("cursor", cursor));
    }
    api.get(&format!("data/buckets/{bucket}/objects"), &query)
        .await
}

/// Every object below `prefix`, following all pages; stale ranges are reported once.
pub async fn list_all(api: &Api, bucket: &str, prefix: &str) -> Result<Vec<ObjectEntry>, CliError> {
    let mut objects = Vec::new();
    let mut cursor = None;
    loop {
        let page = list_page(api, bucket, prefix, false, cursor).await?;
        if !page.stale_ranges.is_empty() {
            eprintln!(
                "warning: {} key ranges were listed from a copy that may be behind",
                page.stale_ranges.len()
            );
        }
        objects.extend(page.objects);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(objects),
        }
    }
}

/// The current entry of exactly `key`, if the bucket has one.
pub async fn find_object(
    api: &Api,
    bucket: &str,
    key: &str,
) -> Result<Option<ObjectEntry>, CliError> {
    let page = list_page(api, bucket, key, false, None).await?;
    Ok(page.objects.into_iter().find(|entry| entry.key == key))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(node: &str, set: Option<&str>) -> BucketHit {
        BucketHit {
            bucket: "data".into(),
            node_id: node.into(),
            group_id: "g".into(),
            group_name: None,
            created_at: String::new(),
            set_id: set.map(Into::into),
            public: false,
        }
    }

    fn page(hits: Vec<BucketHit>) -> BucketPage {
        BucketPage {
            hits,
            nodes_queried: 3,
            ..BucketPage::default()
        }
    }

    #[test]
    fn parses_remote_paths() {
        let path = RemotePath::parse("s3://data/raw/a.txt").unwrap();
        assert_eq!(
            (path.bucket.as_str(), path.key.as_str()),
            ("data", "raw/a.txt")
        );
        assert_eq!(RemotePath::parse("data").unwrap().folder(), "");
        assert_eq!(RemotePath::parse("data/raw").unwrap().folder(), "raw/");
        assert_eq!(RemotePath::parse("data/raw/").unwrap().folder(), "raw/");
        assert!(RemotePath::parse("/abs/path").is_err());
    }

    #[test]
    fn prefers_local_node() {
        let page = page(vec![hit("a", None), hit("b", None)]);
        let placement = choose_node("data", &page, Some("b"), None).unwrap();
        assert_eq!(placement.node_id, "b");
    }

    #[test]
    fn refuses_ambiguous_name() {
        let page = page(vec![hit("a", None), hit("b", None)]);
        let error = choose_node("data", &page, Some("c"), None).unwrap_err();
        assert!(error.to_string().contains("--node"), "{error}");
        let chosen = choose_node("data", &page, Some("c"), Some("a")).unwrap();
        assert_eq!(chosen.node_id, "a");
        assert!(choose_node("data", &page, None, Some("z")).is_err());
    }

    #[test]
    fn routes_distributed_member() {
        let page = page(vec![hit("a", Some("set")), hit("b", Some("set"))]);
        let placement = choose_node("data", &page, Some("c"), None).unwrap();
        assert_eq!(placement.node_id, "a");
        assert_eq!(placement.set_id.as_deref(), Some("set"));
    }

    /// Answers each request with the body of the first route that its path holds, else with 404.
    async fn serve(routes: Vec<(&'static str, String)>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let own = base.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = vec![0; 8192];
                let read = stream.read(&mut head).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&head[..read]).to_string();
                let found = routes.iter().find(|(path, _)| head.contains(path));
                let (status, body) = match found {
                    Some((_, body)) => ("200 OK", body.replace("BASE", &own)),
                    None => ("404 Not Found", "{\"error\": \"not found\"}".to_string()),
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        base
    }

    // The search shows one member of a distributed bucket. A named one is taken when it says that
    // it is a member, also beside an ordinary bucket of the same name.
    #[tokio::test]
    async fn named_member_asked() {
        let found = page(vec![hit("a", Some("set")), hit("c", None)]);
        let realm =
            "{\"nodes\": [{\"node_id\": \"b\", \"info\": {\"urls\": {\"api\": \"BASE\"}}}]}";
        let mut routes = vec![
            ("search/buckets", serde_json::to_string(&found).unwrap()),
            ("system/realm", realm.to_string()),
        ];
        let api = Api::new(&serve(routes.clone()).await, None).unwrap();
        let error = locate(&api, "data", Some("b")).await.err().unwrap();
        assert!(error.to_string().contains("not on node b"), "{error}");

        let set = "{\"set_id\": \"set\", \"group_id\": \"g\"}".to_string();
        routes.push(("data/buckets/data/distribution", set));
        let api = Api::new(&serve(routes).await, None).unwrap();
        let (placement, _) = locate(&api, "data", Some("b")).await.unwrap();
        assert_eq!(
            (placement.node_id.as_str(), placement.group_id.as_str()),
            ("b", "g")
        );
    }

    #[test]
    fn reports_partial_search() {
        let mut page = page(vec![hit("a", None)]);
        page.hits[0].bucket = "other".into();
        page.nodes_failed = 1;
        let error = choose_node("data", &page, None, None).unwrap_err();
        assert!(error.to_string().contains("1 of 3 nodes"), "{error}");
    }

    #[test]
    fn merges_later_pages() {
        let mut found = BucketPage::default();
        let mut first = page(vec![hit("a", None)]);
        first.hits[0].bucket = "data-old".into();
        first.next_cursor = Some("c1".into());
        merge_page(&mut found, first, "data");
        assert!(found.hits.is_empty());
        assert_eq!(found.next_cursor.as_deref(), Some("c1"));
        let mut second = page(vec![hit("b", None)]);
        second.nodes_failed = 1;
        merge_page(&mut found, second, "data");
        assert_eq!(found.hits.len(), 1);
        assert_eq!(found.nodes_failed, 1);
        assert!(found.next_cursor.is_none());
        let placement = choose_node("data", &found, None, None).unwrap();
        assert_eq!(placement.node_id, "b");
    }

    #[test]
    fn reads_content_digest() {
        let entry = ObjectEntry {
            key: "k".into(),
            size: Some(1),
            etag: None,
            last_modified: None,
            content_type: None,
            content_id: Some(format!("{CONTENT_PREFIX}abc")),
        };
        assert_eq!(entry.blake3(), Some("abc"));
    }

    #[test]
    fn refuses_local_paths() {
        // Paths with a backslash, an empty bucket and a bucket with a space are refused; keys stay
        // as given.
        for raw in [
            r"C:\data\a.txt",
            r"data\a.txt",
            "s3://",
            "",
            "my data/a.txt",
        ] {
            assert!(RemotePath::parse(raw).is_err(), "{raw}");
        }
        let path = RemotePath::parse("s3://data/run 1/\u{e4} b.txt").unwrap();
        assert_eq!(
            (path.bucket.as_str(), path.key.as_str()),
            ("data", "run 1/\u{e4} b.txt")
        );
        assert!(is_explicit("s3://data") && !is_explicit("data/x"));
    }

    #[test]
    fn refuses_mixed_sets() {
        // Copies in different distributed sets are ambiguous unless the local node holds one.
        let sets = page(vec![hit("a", Some("s1")), hit("b", Some("s2"))]);
        assert!(choose_node("data", &sets, None, None).is_err());
        assert_eq!(
            choose_node("data", &sets, Some("b"), None).unwrap().node_id,
            "b"
        );
        let mixed = page(vec![hit("a", Some("s1")), hit("b", None)]);
        assert!(choose_node("data", &mixed, Some("c"), None).is_err());
    }
}
