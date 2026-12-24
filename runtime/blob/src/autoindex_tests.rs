//! Tests autoindex parsing for nginx and Apache pages, link sanitizing and fetch limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::egress::EgressPolicy;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn test_guard() -> EgressGuard {
    EgressGuard::new(EgressPolicy::loopback()).unwrap()
}

const NGINX_FIXTURE: &str = include_str!("../tests/fixtures/autoindex_nginx.html");
const APACHE_PRE_FIXTURE: &str = include_str!("../tests/fixtures/apache_pre.html");
const APACHE_TABLE_FIXTURE: &str = include_str!("../tests/fixtures/apache_table.html");
const NON_INDEX_FIXTURE: &str = include_str!("../tests/fixtures/non_index.html");

fn epoch(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
}

#[test]
fn parses_nginx_autoindex() {
    let entries = parse_autoindex("/download/", NGINX_FIXTURE).unwrap();

    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0].name, "patches");
    assert!(entries[0].is_dir);
    assert_eq!(entries[0].size, None);
    assert_eq!(entries[1].name, "nginx-0.1.0.tar.gz");
    assert!(!entries[1].is_dir);
    assert_eq!(entries[1].size, Some(220_038));
    assert_eq!(entries[1].modified, Some(epoch(1_096_990_740)));
    assert_eq!(entries[3].name, "release notes.txt");
    assert_eq!(entries[3].size, Some(1_024));
}

#[test]
fn parses_apache_pre() {
    let entries = parse_autoindex("/refseq/release/", APACHE_PRE_FIXTURE).unwrap();

    // The parent link and the absolute footer URL are not index rows.
    let names = entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "announcements",
            "complete",
            "viral",
            "README",
            "RELEASE_NUMBER"
        ]
    );
    assert!(entries[0].is_dir);
    assert_eq!(entries[0].modified, Some(epoch(1_783_601_880)));
    let readme = &entries[3];
    assert!(!readme.is_dir);
    assert_eq!(readme.size, Some(18 * 1024));
    let release_number = &entries[4];
    assert_eq!(release_number.size, Some(4));
}

#[test]
fn parses_apache_table() {
    let entries = parse_autoindex("/pub/data/", APACHE_TABLE_FIXTURE).unwrap();

    // Sort links (?C=N;O=D) and the parent row are skipped.
    let names = entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["genomes", "checksums.txt", "reads&meta.tsv"]);
    assert!(entries[0].is_dir);
    assert_eq!(entries[0].modified, Some(epoch(1_783_606_800)));
    assert_eq!(entries[1].size, Some((2.5f64 * 1024.0) as u64));
    assert_eq!(entries[2].size, Some(731));
}

#[test]
fn rejects_non_index() {
    assert_eq!(parse_autoindex("/", NON_INDEX_FIXTURE), None);
}

// A `>` inside a quoted attribute does not end the tag, so the link after it still counts.
#[test]
fn quoted_angle_bracket() {
    let html = r#"<html><head><title>Index of /dir/</title></head><body><pre>
<a title="x > y" href="file.txt">file.txt</a>   2024-01-02 10:00   5
<a href="next.txt" title="a > b">next.txt</a>   03-Feb-2024 11:30   7
</pre></body></html>"#;

    let entries = parse_autoindex("/dir/", html).unwrap();

    let rows = entries
        .iter()
        .map(|entry| (entry.name.as_str(), entry.size))
        .collect::<Vec<_>>();
    assert_eq!(rows, [("file.txt", Some(5)), ("next.txt", Some(7))]);
    assert_eq!(entries[0].modified, Some(epoch(1_704_189_600)));
    assert_eq!(entries[1].modified, Some(epoch(1_706_959_800)));
}

#[test]
fn sanitizes_listing_hrefs() {
    let html = r##"<html><head><title>Index of /base/dir</title></head><body><pre>
<a href="../">../</a>
<a href="../evil.txt">../evil.txt</a>
<a href="%2e%2e/">dotdot</a>
<a href="/outside/path/">outside</a>
<a href="/base/dir/child2/">child2/</a>
<a href="/base/dir/deep/nested.txt">nested</a>
<a href="sub/dir.txt">nested relative</a>
<a href="?C=N;O=D">sort</a>
<a href="#section">fragment</a>
<a href="mailto:admin@example.org">mail</a>
<a href="https://other.example.org/file.txt">full url</a>
<a href="./child/">child/</a>
<a href="foo%20bar.txt">foo bar.txt</a>
</pre></body></html>"##;

    let entries = parse_autoindex("/base/dir/", html).unwrap();

    let names = entries
        .iter()
        .map(|entry| (entry.name.as_str(), entry.is_dir))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [("child2", true), ("child", true), ("foo bar.txt", false)]
    );
}

async fn spawn_index_server(
    routes: Vec<(&'static str, &'static str, String)>,
) -> (tokio::task::JoinHandle<()>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let routes = routes.clone();
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 4096];
                let mut request = Vec::new();
                loop {
                    let Ok(read) = socket.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8_lossy(&request).into_owned();
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_string();
                let response = match routes.iter().find(|(route_path, ..)| *route_path == path) {
                    Some((_, "redirect", location)) => format!(
                        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    ),
                    Some((_, content_type, body)) => format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    ),
                    None => {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (server, format!("http://{address}"))
}

fn index_page(title_path: &str, rows: &str) -> String {
    format!(
        "<html><head><title>Index of {title_path}</title></head><body><h1>Index of {title_path}</h1><hr><pre><a href=\"../\">../</a>\n{rows}</pre><hr></body></html>"
    )
}

/// A page of `config`'s source from its root, after the path `after` names.
async fn page(
    config: &HashMap<String, String>,
    after: &[&str],
    limit: usize,
    (recursive, files_only): (bool, bool),
) -> Result<(Vec<SourceEntry>, bool), StagingSourceError> {
    let after = after.iter().map(ToString::to_string).collect();
    let guard = test_guard();
    list_http_autoindex(&guard, config, "", after, limit, recursive, files_only).await
}

#[tokio::test]
async fn lists_limited_autoindex() {
    let rows = concat!(
        "<a href=\"sub/\">sub/</a>                 19-Jul-2026 10:00       -\n",
        "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n",
        "<a href=\"b.txt\">b.txt</a>               19-Jul-2026 10:02       20\n",
    );
    let (server, endpoint) = spawn_index_server(vec![(
        "/data/",
        "text/html; charset=utf-8",
        index_page("/data/", rows),
    )])
    .await;
    let config = HashMap::from([
        ("endpoint".to_string(), endpoint),
        ("root".to_string(), "data".to_string()),
    ]);

    let (entries, truncated) = page(&config, &[], 2, (false, false)).await.unwrap();

    // Pages follow name order; the next one continues after the last name listed.
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].name, "a.txt");
    assert_eq!(entries[0].kind, SourceEntryKind::File);
    assert_eq!(entries[0].size, Some(10));
    assert_eq!(entries[1].name, "b.txt");
    assert!(truncated);

    let (entries, truncated) = page(&config, &["b.txt"], 2, (false, false)).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "sub");
    assert_eq!(entries[0].kind, SourceEntryKind::Directory);
    assert!(!truncated);

    server.abort();
    let _ = server.await;
}

// A redirected index fetch of a paced task takes one token per hop.
#[tokio::test]
async fn redirect_hops_paced() {
    use crate::pace::{Pace, paced};
    let rows = "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n";
    let (server, endpoint) = spawn_index_server(vec![
        ("/data/", "redirect", "/moved/".to_string()),
        ("/moved/", "text/html", index_page("/moved/", rows)),
    ])
    .await;
    let config = HashMap::from([
        ("endpoint".to_string(), endpoint),
        ("root".to_string(), "data".to_string()),
    ]);
    let pace = Pace::new(ulid::Ulid::from_bytes([4; 16]), 4);
    let start = std::time::Instant::now();
    let listed = paced(pace, page(&config, &[], 10, (false, false))).await;
    let (entries, _) = listed.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "a.txt");
    assert!(start.elapsed() >= Duration::from_millis(250));
    server.abort();
    let _ = server.await;
}

/// A chain of directory indexes, `depth` deep, with `file` in the top index when given.
fn chain(depth: usize, file: Option<&str>) -> Vec<(&'static str, &'static str, String)> {
    (0..=depth)
        .map(|level| {
            let path: &'static str = format!("/{}", "d/".repeat(level)).leak();
            let mut rows = "<a href=\"d/\">d/</a>     19-Jul-2026 10:00       -\n".to_string();
            if let Some(file) = file.filter(|_| level == 0) {
                rows.push_str(&format!(
                    "<a href=\"{file}\">{file}</a>     19-Jul-2026 10:00       5\n"
                ));
            }
            (path, "text/html", index_page(path, &rows))
        })
        .collect()
}

#[tokio::test]
async fn bounds_index_fetches() {
    // Without one entry after the fetch budget the walk fails: no page could move on.
    let (server, endpoint) = spawn_index_server(chain(MAX_INDEX_FETCHES, None)).await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);
    let walked = page(&config, &[], 10, (true, true)).await;
    assert!(matches!(walked, Err(StagingSourceError::InvalidListing(_))));
    server.abort();
    let _ = server.await;

    // With an entry the walk stops at the budget and reports more.
    let (server, endpoint) = spawn_index_server(chain(MAX_INDEX_FETCHES, Some("a.txt"))).await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);
    let (entries, truncated) = page(&config, &[], 10, (true, true)).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert!(truncated);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn lists_autoindex_recursively() {
    let root_rows = concat!(
        "<a href=\"sub/\">sub/</a>                 19-Jul-2026 10:00       -\n",
        "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n",
    );
    let sub_rows = "<a href=\"nested.txt\">nested.txt</a>      19-Jul-2026 10:03       30\n";
    let (server, endpoint) = spawn_index_server(vec![
        ("/", "text/html", index_page("/", root_rows)),
        ("/sub/", "text/html", index_page("/sub/", sub_rows)),
    ])
    .await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);

    let (entries, truncated) = page(&config, &[], 10, (true, true)).await.unwrap();

    let paths = entries
        .iter()
        .map(|entry| entry.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths, ["a.txt", "sub/nested.txt"]);
    assert!(!truncated);

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn rejects_json_content() {
    let (server, endpoint) = spawn_index_server(vec![(
        "/",
        "application/json",
        "{\"not\":\"an index\"}".to_string(),
    )])
    .await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);

    let error = page(&config, &[], 10, (false, false)).await.unwrap_err();
    assert!(matches!(error, StagingSourceError::NoIndex(_)), "{error:?}");

    server.abort();
    let _ = server.await;
}

// A folder with its own start page never becomes an index, unlike a broken connection.
#[tokio::test]
async fn start_page_lasts() {
    let (server, endpoint) =
        spawn_index_server(vec![("/", "text/html", NON_INDEX_FIXTURE.to_string())]).await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);

    let error = page(&config, &[], 10, (false, false)).await.unwrap_err();
    assert!(matches!(error, StagingSourceError::NoIndex(_)), "{error:?}");

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn index_size_bounded() {
    let index = index_page("/", "<a href=\"a.txt\">a.txt</a>  19-Jul-2026 10:01  10\n");
    let exact = format!("{index}{}", " ".repeat(MAX_INDEX_BYTES - index.len()));
    let over = format!("{exact} ");
    let (server, endpoint) = spawn_index_server(vec![
        ("/exact/", "text/html", exact),
        ("/over/", "text/html", over),
    ])
    .await;
    let list = async |root: &str| {
        let config = HashMap::from([
            ("endpoint".to_string(), endpoint.clone()),
            ("root".to_string(), root.to_string()),
        ]);
        page(&config, &[], 10, (false, false)).await
    };

    let (entries, _) = list("exact").await.unwrap();
    assert_eq!(entries.len(), 1);
    let error = list("over").await.unwrap_err();
    assert!(
        matches!(&error, StagingSourceError::ListError(message) if message.contains("size limit")),
        "{error:?}"
    );

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn errors_hide_credentials() {
    const CANARY: &str = "canary-346-index";
    let (server, endpoint) = spawn_index_server(vec![(
        "/",
        "application/json",
        "{\"not\":\"an index\"}".to_string(),
    )])
    .await;
    // Accepts and closes every connection, so each request fails in transport.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closing = format!("http://{}/", listener.local_addr().unwrap());
    let closer = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });

    let token = HashMap::from([("token".to_string(), CANARY.to_string())]);
    let password = HashMap::from([
        ("username".to_string(), "reader".to_string()),
        ("password".to_string(), CANARY.to_string()),
    ]);
    let mut shown = Vec::new();
    for (endpoint, secret) in [
        (endpoint.clone(), token.clone()),
        (endpoint, password.clone()),
        (closing.clone(), token),
        (closing.clone(), password),
        // A key written into the address query must not come back either.
        (format!("{closing}?token={CANARY}"), HashMap::new()),
    ] {
        let mut config = secret;
        config.insert("endpoint".to_string(), endpoint);
        let error = page(&config, &[], 10, (false, false)).await.unwrap_err();
        shown.push(format!("{error} {error:?}"));
    }
    assert_eq!(shown.len(), 5);
    assert!(shown[4].contains("http request failed"), "{}", shown[4]);
    for text in shown {
        assert!(!text.contains(CANARY), "{text}");
    }

    closer.abort();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn strict_blocks_index() {
    // The autoindex client is no longer a raw reqwest client.
    let (server, endpoint) =
        spawn_index_server(vec![("/", "text/html", index_page("/", ""))]).await;
    let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);

    let error = list_http_autoindex(&guard, &config, "", Vec::new(), 10, false, false)
        .await
        .unwrap_err();

    assert!(matches!(error, StagingSourceError::EgressDenied(_)));

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn maps_missing_directory() {
    let (server, endpoint) = spawn_index_server(Vec::new()).await;
    let config = HashMap::from([("endpoint".to_string(), endpoint)]);

    let error = list_http_autoindex(
        &test_guard(),
        &config,
        "missing",
        Vec::new(),
        10,
        false,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(error, StagingSourceError::NotFound);

    server.abort();
    let _ = server.await;
}
